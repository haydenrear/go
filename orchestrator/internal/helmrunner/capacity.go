// helmrunner/capacity.go
package helmrunner

import (
	"context"
	"errors"
	"log"
	"time"

	batchv1 "k8s.io/api/batch/v1"
)

// active if: not succeeded, and either Active>0 or (Failed==0 && Active==0) i.e., pending/starting.
// We treat "terminal failed" (Failed>0 && Active==0) as not active.
func isActiveJob(j *batchv1.Job) bool {
	if j.Status.Succeeded > 0 {
		return false
	}
	// terminal failed
	if j.Status.Failed > 0 && j.Status.Active == 0 {
		return false
	}
	// pending, starting, or running
	return true
}

func (r *Runner) countActiveJobs(ctx context.Context) (int, error) {
	return r.installer.countActiveJobs(ctx)
}

var errLostRace = errors.New("lost capacity race; retry")

func (r *Runner) waitForRoomThen(ctx context.Context, maxActive int, toDo func(context.Context) error) error {
	if maxActive <= 0 {
		return toDo(ctx) // unlimited -> just do it
	}

	t := time.NewTicker(r.cfg.ScanInterval)
	defer t.Stop()

	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}

		active, err := r.countActiveJobs(ctx)
		if err != nil {
			log.Printf("capacity: countActiveJobs error: %v", err)
		} else if active < maxActive {
			// One admission attempt wrapped in an inner func so defer runs each time.
			attempt := func() error {
				if err := r.capMu.Acquire(ctx); err != nil {
					return err
				}
				defer func() {
					if relErr := r.capMu.Release(ctx); relErr != nil {
						log.Printf("capacity: release lock error: %v", relErr)
					}
				}()

				// Re-check under the lock to close the race.
				activeAgain, err2 := r.countActiveJobs(ctx)
				if err2 != nil {
					return err2
				}
				if activeAgain >= maxActive {
					return errLostRace
				}

				// IMPORTANT: keep the critical section small.
				// If `toDo` is long-running (like a Helm install), consider making
				// `toDo` do only the tiny admission step (e.g., namespace create),
				// then perform the long work AFTER this function returns.
				return toDo(ctx)
			}()

			switch {
			case attempt == nil:
				return nil
			case errors.Is(attempt, errLostRace):
				// lost the race; fall through to wait + retry
			case attempt != nil:
				// real error (incl. acquire/count errors)
				log.Printf("capacity: admission attempt error: %v", attempt)
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}
