package helm_client

import (
	"context"

	"github.com/haydenrear/orchestrator/internal/installer"
	"helm.sh/helm/v3/pkg/release"
)

// HelmClient defines the interface for Helm operations
type HelmClient interface {
	GetReleaseStatus(ctx context.Context, settings *installer.EnvSettings, ns, name string) (release.Status, bool, error)
	UninstallRelease(ctx context.Context, settings *installer.EnvSettings, ns, name string) error
}
