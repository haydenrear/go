package app

import (
	"github.com/haydenrear/orchestrator/internal/helmrunner"
	"github.com/haydenrear/orchestrator/internal/kafka"
	"github.com/haydenrear/orchestrator/internal/orchestrator"
)

type OrchestratorApp struct {
	Runner       *helmrunner.Runner
	Janitor      *helmrunner.Janitor
	Orchestrator *orchestrator.Orchestrator
	Consumer     kafka.ConsumerClient
}

func NewOrchestratorApp(
	Runner *helmrunner.Runner,
	Janitor *helmrunner.Janitor,
	Orchestrator *orchestrator.Orchestrator,
	Consumer kafka.ConsumerClient,
) *OrchestratorApp {
	return &OrchestratorApp{Runner: Runner, Janitor: Janitor, Orchestrator: Orchestrator, Consumer: Consumer}
}
