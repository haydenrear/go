package helm_client

import (
	"context"

	"github.com/haydenrear/orchestrator/internal/installer"
	"helm.sh/helm/v3/pkg/release"
)

type MockHelmClient struct {
}

func (h MockHelmClient) GetReleaseStatus(ctx context.Context, settings *installer.EnvSettings, ns, name string) (release.Status, bool, error) {
	return release.StatusDeployed, true, nil
}

func (h MockHelmClient) UninstallRelease(ctx context.Context, settings *installer.EnvSettings, ns, name string) error {
	return nil
}
