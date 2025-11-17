package helm_client

import (
	"context"

	"github.com/haydenrear/orchestrator/internal/installer"
	"helm.sh/helm/v3/pkg/release"
)

type MockHelmClient struct {
	ReleaseStatus       func() (release.Status, bool, error)
	UninstallFn         func(ctx context.Context, settings *installer.EnvSettings, ns, name string) error
	UninstalledReleases []UninstalledRelease
}

type UninstalledRelease struct {
	Namespace string
	Name      string
}

func (h MockHelmClient) GetReleaseStatus(ctx context.Context, settings *installer.EnvSettings, ns, name string) (release.Status, bool, error) {
	if h.ReleaseStatus != nil {
		return h.ReleaseStatus()
	}
	return release.StatusDeployed, true, nil
}

func (h *MockHelmClient) UninstallRelease(ctx context.Context, settings *installer.EnvSettings, ns, name string) error {
	if h.UninstalledReleases == nil {
		h.UninstalledReleases = []UninstalledRelease{}
	}
	h.UninstalledReleases = append(h.UninstalledReleases, UninstalledRelease{Namespace: ns, Name: name})

	if h.UninstallFn != nil {
		return h.UninstallFn(ctx, settings, ns, name)
	}
	return nil
}
