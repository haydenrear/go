package helmrunner

import (
	"context"
	"log"
	"strings"
	"sync"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// JanitorConfig controls how the cleanup loop behaves.
type JanitorConfig struct {
	// Consider jobs older than this TTL as expired if not finished (Succeeded or terminal Failed)
	TTL time.Duration
	// How often to scan for expired jobs
	ScanInterval time.Duration
	// If true, delete the namespace after uninstalling the Helm release
	DeleteNamespace bool
	// Optional: namespace prefix for job runs (default "jobs-")
	NamespacePrefix string
	// Optional: label key that carries the runID (default "runID")
	RunIDLabel string
}

func (jc *JanitorConfig) normalize() {
	if jc.ScanInterval <= 0 {
		jc.ScanInterval = 30 * time.Second
	}
	if jc.TTL <= 0 {
		jc.TTL = 30 * time.Minute
	}
	if jc.NamespacePrefix == "" {
		jc.NamespacePrefix = "jobs-"
	}
	if jc.RunIDLabel == "" {
		jc.RunIDLabel = "runID"
	}
}

// StartJanitor launches a background goroutine that periodically scans all namespaces
// starting with NamespacePrefix, and for each Job:
//   - if Succeeded: optionally clean up (noop if you already do it in HandleEvent)
//   - if Active and age > TTL: uninstall Helm release & (optionally) delete namespace
//
// It returns a stop function that will block until the janitor exits (via WaitGroup).
func (r *Runner) StartJanitor(parent context.Context, cfg JanitorConfig) (stop func()) {
	cfg.normalize()

	ctx, cancel := context.WithCancel(parent)
	var wg sync.WaitGroup
	wg.Add(1)

	go func() {
		defer wg.Done()
		t := time.NewTicker(cfg.ScanInterval)
		defer t.Stop()

		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				r.scanOnce(ctx, cfg) // log errors internally; keep loop going
			}
		}
	}()

	return func() {
		cancel()
		wg.Wait()
	}
}

// scanOnce performs a single sweep.
func (r *Runner) scanOnce(ctx context.Context, cfg JanitorConfig) {
	nsList, err := r.kube.ListNamespaces(ctx)
	if err != nil {
		log.Printf("janitor: list namespaces error: %v", err)
		return
	}

	now := time.Now()

	for _, ns := range nsList.Items {
		if !strings.HasPrefix(ns.Name, cfg.NamespacePrefix) {
			continue
		}

		jobs, err := r.kube.List(ctx, metav1.ListOptions{}, ns.Name)
		if err != nil {
			log.Printf("janitor: list jobs error in ns=%s: %v", ns.Name, err)
			continue
		}

		for _, j := range jobs.Items {
			runID := j.Labels[cfg.RunIDLabel]
			if runID == "" {
				// Not one of ours
				continue
			}

			state := jobState(&j)
			switch state {
			case jobSucceeded:
				// Usually already cleaned by your HandleEvent; no action required.
				continue

			case jobFailedTerminal:
				// Terminal failed; clean up
				log.Printf("janitor: cleaning failed job ns=%s name=%s runID=%s", ns.Name, j.Name, runID)
				if err := r.CleanupRun(ctx, UninstallEvent{runID, true}, cfg.DeleteNamespace); err != nil {
					log.Printf("janitor: cleanup failed for runID=%s: %v", runID, err)
				}
				continue

			case jobActive:
				start := jobStartTime(&j)
				if start.IsZero() {
					// Fallback to metadata if StartTime missing
					start = j.CreationTimestamp
				}
				age := now.Sub(start.Time)
				if age > cfg.TTL {
					log.Printf("janitor: expiring active job ns=%s name=%s runID=%s age=%s > TTL=%s",
						ns.Name, j.Name, runID, age, cfg.TTL)
					if err := r.CleanupRun(ctx, UninstallEvent{runID, true}, cfg.DeleteNamespace); err != nil {
						log.Printf("janitor: cleanup error for runID=%s: %v", runID, err)
					}
				}
			}
		}
	}
}

type jobLifecycle int

const (
	jobActive jobLifecycle = iota
	jobSucceeded
	jobFailedTerminal
)

func jobState(j *batchv1.Job) jobLifecycle {
	// Completed
	if j.Status.Succeeded > 0 {
		return jobSucceeded
	}
	// Terminal failed (no active pods, failure recorded)
	if j.Status.Failed > 0 && j.Status.Active == 0 {
		return jobFailedTerminal
	}
	// Still running
	return jobActive
}

func jobStartTime(j *batchv1.Job) metav1.Time {
	// Prefer controller-observed StartTime if present
	if j.Status.StartTime != nil {
		return *j.Status.StartTime
	}
	return metav1.Time{}
}
