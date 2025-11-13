package orchestrator

import (
	"context"
	"log"

	"github.com/haydenrear/orchestrator/internal/events"
	"github.com/haydenrear/orchestrator/internal/helmrunner"
)

type Orchestrator struct {
	Runner *helmrunner.Runner
	// (optionally add a producer to emit follow-up events / DLQ)
}

// NewOrchestrator creates an Orchestrator with constructor injection
// This constructor is used by go-ioc for dependency injection
func NewOrchestrator(r *helmrunner.Runner) *Orchestrator {
	return &Orchestrator{Runner: r}
}

func (o *Orchestrator) Dispatch(ctx context.Context, ev events.IndexEvent) error {
	switch e := ev.(type) {
	case *events.SourcesAssignedEvent:
		// Kick off/install job and wait (your Runner.HandleEvent already waits and uninstalls on success)
		return o.Runner.HandleEvent(ctx, *e)

	default:
		log.Printf("unhandled event kind: %s", ev.Kind())
		uninstallEvent := TryUninstallEvent(ev)

		if uninstallEvent.DoUninstall {
			return o.Runner.CleanupRun(ctx, uninstallEvent, true)
		} else {
			log.Printf("Received fail event but did not uninstall %v", ev)
		}

		return nil
	}

}

func TryUninstallEvent(e events.IndexEvent) helmrunner.UninstallEvent {

	switch e := e.(type) {
	case *events.SourcesAssignedFailedEvent:
		// Early failure while assigning — ensure cleanup
		log.Printf("received SourcesAssignedFailedEvent; cleaning up runID=%s", e.RunID)
		return helmrunner.UninstallEvent{RunId: e.RunID, DoUninstall: true}

	case *events.SourcesAssignedErrorEvent:
		// Assignment error — ensure cleanup
		log.Printf("received SourcesAssignedErrorEvent; cleaning up runID=%s", e.RunID)
		return helmrunner.UninstallEvent{RunId: e.RunID}

	case *events.IndexingFinishedEvent:
		// Terminal success from somewhere else in the pipeline — ensure the job is gone
		log.Printf("received IndexingFinishedEvent; cleaning up runID=%s", e.RunID)
		return helmrunner.UninstallEvent{RunId: e.RunID, DoUninstall: true}

	case *events.IndexingErrEvent:
		// Terminal error — clean up job resources
		return helmrunner.UninstallEvent{RunId: e.RunID, DoUninstall: e.IsTerminal}

	default:
		log.Printf("unhandled event kind: %s", e.Kind())
		return helmrunner.UninstallEvent{}
	}
}
