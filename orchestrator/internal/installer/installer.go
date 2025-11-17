package installer

import (
	"container/list"
	"context"
	"log"

	"helm.sh/helm/v3/pkg/cli"
)

type Installer interface {
	DoInstallOrUpgrade(ctx context.Context, ns string, values map[string]any, name string) error
	CountActiveJobs(ctx context.Context) (int, error)
}

type EnvSettings struct {
	cli.EnvSettings
}

func NewEnvSettings() *EnvSettings {
	return &EnvSettings{
		cli.EnvSettings{},
	}
}

type NoOpInstaller struct {
	MockItems            *list.List
	ActiveJobs           func() int
	InstallOrUpgradeFn   func(ctx context.Context, ns string, values map[string]any, name string) error
	InstalledReleases    []installedRelease
	CountActiveJobsError error
}

type installedRelease struct {
	Namespace string
	Name      string
	Values    map[string]any
}

func (r *NoOpInstaller) DoInstallOrUpgrade(ctx context.Context, ns string, values map[string]any, name string) error {
	log.Printf("Did install")
	if r.InstalledReleases == nil {
		r.InstalledReleases = []installedRelease{}
	}
	r.InstalledReleases = append(r.InstalledReleases, installedRelease{Namespace: ns, Name: name, Values: values})

	if r.MockItems == nil {
		r.MockItems = list.New()
	}
	r.MockItems.PushFront("did!")

	if r.InstallOrUpgradeFn != nil {
		return r.InstallOrUpgradeFn(ctx, ns, values, name)
	}
	return nil
}

func (r *NoOpInstaller) CountActiveJobs(ctx context.Context) (int, error) {
	log.Printf("Did count active jobs")
	if r.CountActiveJobsError != nil {
		return 0, r.CountActiveJobsError
	}
	if r.ActiveJobs != nil {
		return r.ActiveJobs(), nil
	}
	return 0, nil
}
