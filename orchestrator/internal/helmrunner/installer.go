package helmrunner

import (
	"container/list"
	"context"
	"log"
	"strings"

	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart/loader"
	"helm.sh/helm/v3/pkg/cli"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

type Installer interface {
	doInstallOrUpgrade(ctx context.Context, ns string, values map[string]any, name string) error
	countActiveJobs(ctx context.Context) (int, error)
}

type KubernetesInstaller struct {
	kube      KubernetesClient
	chartPath string
	settings  *cli.EnvSettings
	cfg       Config
}

type NoOpInstaller struct {
	MockItems *list.List
}

func (r NoOpInstaller) doInstallOrUpgrade(ctx context.Context, ns string, values map[string]any, name string) error {
	log.Printf("Did install")
	if r.MockItems.PushFront("did!") == nil {
		log.Printf("Unable to add to list.")
	}
	return nil
}

func (r NoOpInstaller) countActiveJobs(ctx context.Context) (int, error) {
	log.Printf("Did install")
	return 0, nil
}

func (r KubernetesInstaller) countActiveJobs(ctx context.Context) (int, error) {
	nsList, err := r.kube.ListNamespaces(ctx)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, ns := range nsList.Items {
		if !strings.HasPrefix(ns.Name, r.cfg.NamespacePrefix) {
			continue
		}
		jobs, err := r.kube.List(ctx, metav1.ListOptions{}, ns.Name)
		if err != nil {
			return 0, err
		}
		for _, j := range jobs.Items {
			if isActiveJob(&j) {
				total++
			}
		}
	}
	return total, nil
}

func (r KubernetesInstaller) doInstallOrUpgrade(ctx context.Context, ns string, values map[string]any, name string) error {
	chart, err := loader.Load(r.chartPath)
	if err != nil {
		return err
	}

	cfg := new(action.Configuration)

	if err := cfg.Init(r.settings.RESTClientGetter(), ns, "secrets", log.Printf); err != nil {
		return err
	}

	log.Printf("Overriding values with %v", values)

	log.Printf("Installing helm chart with values %v", values)

	// create (or reuse) namespace
	if err := r.kube.EnsureNamespace(ctx, ns); err != nil {
		return err
	}

	ins := action.NewInstall(cfg)
	ins.ReleaseName = name
	ins.Namespace = ns
	ins.CreateNamespace = false
	ins.Wait = true
	ins.Timeout = r.cfg.ReleaseTimeout

	// if release exists, do Upgrade instead
	if _, err := cfg.Releases.Last(name); err == nil {
		u := action.NewUpgrade(cfg)
		u.Namespace = ns
		u.Wait = true
		u.Timeout = r.cfg.ReleaseTimeout
		_, err = u.Run(name, chart, values)
		return err
	}

	_, err = ins.Run(chart, values)
	return err
}
