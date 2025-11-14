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
	MockItems  *list.List
	ActiveJobs func() int
}

func (r NoOpInstaller) DoInstallOrUpgrade(ctx context.Context, ns string, values map[string]any, name string) error {
	log.Printf("Did install")
	if r.MockItems == nil {
		r.MockItems = &list.List{}
	}
	if r.MockItems.PushFront("did!") == nil {
		log.Printf("Unable to add to list.")
	}
	return nil
}

func (r NoOpInstaller) CountActiveJobs(ctx context.Context) (int, error) {
	log.Printf("Did install")
	return r.ActiveJobs(), nil
}
