//go:build wireinject
// +build wireinject

package inject

import (
	"github.com/google/wire"
	"github.com/haydenrear/orchestrator/app"
	"github.com/haydenrear/orchestrator/internal/config"
	"github.com/haydenrear/orchestrator/internal/helm_client"
	"github.com/haydenrear/orchestrator/internal/helmrunner"
	"github.com/haydenrear/orchestrator/internal/installer"
	"github.com/haydenrear/orchestrator/internal/kafka"
	"github.com/haydenrear/orchestrator/internal/kubernetes_client"
	"github.com/haydenrear/orchestrator/internal/locker"
	"github.com/haydenrear/orchestrator/internal/orchestrator"
)

var runnerSet = wire.NewSet(
	// basic config
	app.NewOrchestratorApp,
	config.NewHelmConfig,
	config.NewJanitorConfig,
	config.NewKafkaConfig,
	config.NewRunnerConfig,
	helmrunner.NewJanitor,
	helmrunner.NewRunner,
	kubernetes_client.NewRealKubernetesClient,
	installer.NewKubernetesInstaller,
	installer.NewEnvSettings,
	kafka.NewConsumer,
	locker.NewMutexLock,
	orchestrator.NewOrchestrator,
	wire.Struct(new(helm_client.RealHelmClient)),
	wire.Bind(new(helm_client.HelmClient), new(helm_client.RealHelmClient)),
	wire.InterfaceValue(new(kubernetes_client.KubernetesClient), new(kubernetes_client.RealKubernetesClient)),
	wire.InterfaceValue(new(installer.Installer), new(installer.KubernetesInstaller)),
	wire.InterfaceValue(new(kafka.ConsumerClient), new(kafka.RealConsumer)),
	wire.InterfaceValue(new(locker.Locker), new(locker.MutexLock)),
)

func InitializeApp() (*app.OrchestratorApp, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(runnerSet)
	return nil, nil
}

func InitializeRunner() (*helmrunner.Runner, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(runnerSet)
	return nil, nil
}

func InitializeJanitor() (*helmrunner.Janitor, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(runnerSet)
	return nil, nil
}

func InitializeOrchestrator() (*orchestrator.Orchestrator, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(runnerSet)
	return nil, nil
}

func InitializeConsumer() (kafka.ConsumerClient, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(runnerSet)
	return nil, nil
}
