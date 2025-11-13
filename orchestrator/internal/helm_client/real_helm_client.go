package helm_client

import (
	"context"
	"log"

	"github.com/haydenrear/orchestrator/internal/installer"
	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/release"
)

// RealHelmClient implements HelmClient with real Helm API calls
type RealHelmClient struct {
}

func (h RealHelmClient) GetReleaseStatus(ctx context.Context, settings *installer.EnvSettings, ns, name string) (release.Status, bool, error) {
	cfg := new(action.Configuration)
	if err := cfg.Init(settings.RESTClientGetter(), ns, "secrets", log.Printf); err != nil {
		return "", false, err
	}
	rel, err := action.NewGet(cfg).Run(name)
	if err != nil {
		return "", false, nil
	}
	return rel.Info.Status, true, nil
}

func (h RealHelmClient) UninstallRelease(ctx context.Context, settings *installer.EnvSettings, ns, name string) error {
	cfg := new(action.Configuration)
	if err := cfg.Init(settings.RESTClientGetter(), ns, "secrets", log.Printf); err != nil {
		return err
	}
	un := action.NewUninstall(cfg)
	un.Wait = true
	_, err := un.Run(name)
	return err
}
