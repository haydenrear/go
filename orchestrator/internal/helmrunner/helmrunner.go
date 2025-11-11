package helmrunner

import (
	"context"
	"errors"
	"fmt"
	"log"
	"path/filepath"
	"time"

	"github.com/haydenrear/orchestrator/internal/kafka"

	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/cli"
	"helm.sh/helm/v3/pkg/release"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type Config struct {
	Kubeconfig        string
	ChartPath         string
	WorkerConcurrency int
	ReleaseTimeout    time.Duration
}

type Runner struct {
	cfg       Config
	pool      chan struct{}
	kube      *kubernetes.Clientset
	chartPath string
	settings  *cli.EnvSettings
}

func New(ctx context.Context, cfg Config) (*Runner, error) {
	var rc *rest.Config
	var err error
	if cfg.Kubeconfig != "" {
		rc, err = clientcmd.BuildConfigFromFlags("", cfg.Kubeconfig)
	} else {
		rc, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("kubeconfig: %w", err)
	}

	kube, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, fmt.Errorf("kube client: %w", err)
	}

	settings := cli.New()
	settings.KubeConfig = cfg.Kubeconfig

	if cfg.WorkerConcurrency <= 0 {
		cfg.WorkerConcurrency = 4
	}

	return &Runner{
		cfg:       cfg,
		pool:      make(chan struct{}, cfg.WorkerConcurrency),
		kube:      kube,
		chartPath: cfg.ChartPath,
		settings:  settings,
	}, nil
}

func (r *Runner) Close() {}

// HandleEvent maps Kafka event -> Helm install/monitor/uninstall
func (r *Runner) HandleEvent(ctx context.Context, ev kafka.Event) error {
	select {
	case r.pool <- struct{}{}:
	default:
		return errors.New("backpressure: workers busy")
	}
	defer func() { <-r.pool }()

	ns := fmt.Sprintf("jobs-%s", ev.RunID)
	releaseName := fmt.Sprintf("job-%s", ev.RunID)

	// create (or reuse) namespace
	if err := ensureNamespace(ctx, r.kube, ns); err != nil {
		return err
	}

	// idempotency: if release already exists and job finished, quick exit
	st, exists, err := r.releaseStatus(ctx, ns, releaseName)
	if err != nil {
		return err
	}
	if exists && (st == release.StatusDeployed || st == release.StatusPendingUpgrade) {
		log.Printf("release exists; checking job completion runID=%s", ev.RunID)
		if done, _, _ := r.waitForJob(ctx, ns, ev.RunID, 5*time.Second, 0); done {
			// uninstall and return
			_ = r.uninstall(ctx, ns, releaseName)
			return nil
		}
	}

	// install/upgrade chart
	vals := map[string]any{
		"runID":      ev.RunID,
		"libraryDir": filepath.Clean(ev.LibraryDir),
		// put any overrides your chart supports here, for example:
		"postgres": map[string]any{"image": map[string]any{"tag": "16"}},
		"service":  map[string]any{"image": map[string]any{"tag": ev.ImageTag}},
	}
	if err := r.installOrUpgrade(ctx, ns, releaseName, vals); err != nil {
		return fmt.Errorf("helm install: %w", err)
	}

	// wait for completion (Job succeeded)
	done, failed, err := r.waitForJob(ctx, ns, ev.RunID, 5*time.Second, r.cfg.ReleaseTimeout)
	if err != nil {
		return err
	}
	if !done && !failed {
		return errors.New("timeout waiting for job")
	}
	if failed {
		return errors.New("job failed")
	}

	// uninstall release
	if err := r.uninstall(ctx, ns, releaseName); err != nil {
		return err
	}

	// optional: delete namespace
	_ = deleteNamespace(ctx, r.kube, ns)
	return nil
}

func (r *Runner) installOrUpgrade(ctx context.Context, ns, name string, values map[string]any) error {
	chart, err := loader.Load(r.chartPath)
	if err != nil {
		return err
	}

	cfg := new(action.Configuration)
	if err := cfg.Init(r.settings.RESTClientGetter(), ns, "secrets", log.Printf); err != nil {
		return err
	}

	ins := action.NewInstall(cfg)
	ins.ReleaseName = name
	ins.Namespace = ns
	ins.CreateNamespace = false
	ins.Wait = true
	ins.Timeout = r.cfg.ReleaseTimeout

	// if release exists, do Upgrade instead
	if _, err := cfg.Releases.Last(name); err == nil {
		u := action.NewUpgrade(cfg)
		u.Namespace = ns
		u.Wait = true
		u.Timeout = r.cfg.ReleaseTimeout
		_, err = u.Run(name, chart, values)
		return err
	}

	_, err = ins.Run(chart, values)
	return err
}

func (r *Runner) uninstall(ctx context.Context, ns, name string) error {
	cfg := new(action.Configuration)
	if err := cfg.Init(r.settings.RESTClientGetter(), ns, "secrets", log.Printf); err != nil {
		return err
	}
	un := action.NewUninstall(cfg)
	un.Wait = true
	_, err := un.Run(name)
	return err
}

func (r *Runner) releaseStatus(ctx context.Context, ns, name string) (release.Status, bool, error) {
	cfg := new(action.Configuration)
	if err := cfg.Init(r.settings.RESTClientGetter(), ns, "secrets", log.Printf); err != nil {
		return "", false, err
	}
	rel, err := action.NewGet(cfg).Run(name)
	if err != nil {
		return "", false, nil
	}
	return rel.Info.Status, true, nil
}

// waitForJob watches for a Job with label runID=<runID>, name defaults to "work" in your chart
func (r *Runner) waitForJob(ctx context.Context, ns, runID string, pollEvery time.Duration, timeout time.Duration) (done bool, failed bool, err error) {
	ctx, cancel := withOptionalTimeout(ctx, timeout)
	defer cancel()
	req, _ := labels.NewRequirement("runID", selection.Equals, []string{runID})
	sel := labels.NewSelector().Add(*req)

	for {
		select {
		case <-ctx.Done():
			return false, false, nil
		default:
		}
		jobs, err := r.kube.BatchV1().Jobs(ns).List(ctx, metav1.ListOptions{LabelSelector: sel.String()})
		if err != nil {
			return false, false, err
		}
		for _, j := range jobs.Items {
			if j.Status.Succeeded > 0 {
				return true, false, nil
			}
			if j.Status.Failed > 0 && j.Status.Active == 0 {
				return false, true, nil
			}
		}
		time.Sleep(pollEvery)
	}
}

func withOptionalTimeout(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, d)
}
