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

func NewMockConsumer() (*kafka.MockConsumer, error) {
	return &kafka.MockConsumer{}, nil
}

func NewNoOpInstaller() installer.NoOpInstaller {
	return installer.NoOpInstaller{}
}

func NewMockHelmClient() helm_client.MockHelmClient {
	return helm_client.MockHelmClient{}
}

func NewMockKubernetesClient() kubernetes_client.MockKubernetesClient {
	return kubernetes_client.MockKubernetesClient{}
}

var mockRunnerSet = wire.NewSet(
	app.NewOrchestratorApp,
	config.NewHelmConfig,
	config.NewJanitorConfig,
	config.NewKafkaConfig,
	config.NewRunnerConfig,
	helmrunner.NewJanitor,
	helmrunner.NewRunner,
	installer.NewEnvSettings,
	NewMockConsumer,
	NewNoOpInstaller,
	NewMockHelmClient,
	NewMockKubernetesClient,
	NewTest,
	orchestrator.NewOrchestrator,
	wire.InterfaceValue(new(helm_client.HelmClient), new(helm_client.MockHelmClient)),
	wire.InterfaceValue(new(kubernetes_client.KubernetesClient), new(kubernetes_client.MockKubernetesClient)),
	wire.InterfaceValue(new(installer.Installer), new(installer.NoOpInstaller)),
	wire.InterfaceValue(new(kafka.ConsumerClient), new(kafka.MockConsumer)),
	wire.InterfaceValue(new(locker.Locker), new(locker.MutexLock)),
	locker.NewMutexLock,
)

func NewTest(client helm_client.MockHelmClient) *Test {
	return &Test{First: &client}
}

type Test struct {
	First *helm_client.MockHelmClient
}

func InitializeMockApp() (*app.OrchestratorApp, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(mockRunnerSet)
	return nil, nil
}

func MockTest() (*Test, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(mockRunnerSet)
	return nil, nil
}

func MockInitializeRunner() (*helmrunner.Runner, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(mockRunnerSet)
	return nil, nil
}

func MockInitializeJanitor() (*helmrunner.Janitor, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(mockRunnerSet)
	return nil, nil
}

func MockInitializeOrchestrator() (*orchestrator.Orchestrator, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(mockRunnerSet)
	return nil, nil
}

func MockInitializeConsumer() (kafka.ConsumerClient, error) {
	// here "config" is supplied by the caller, not built by Wire
	wire.Build(mockRunnerSet)
	return nil, nil
}
