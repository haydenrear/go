package installer

import (
	"context"
	"log"
	"strings"

	"github.com/haydenrear/orchestrator/internal/config"
	"github.com/haydenrear/orchestrator/internal/kubernetes_client"
	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/chart/loader"
	batchv1 "k8s.io/api/batch/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1"
)

type KubernetesInstaller struct {
	Settings *EnvSettings
	Kube     *kubernetes_client.KubernetesClient
	Cfg      *config.RunnerConfig
}

func NewKubernetesInstaller(Settings *EnvSettings, Kube *kubernetes_client.KubernetesClient, Cfg *config.RunnerConfig) KubernetesInstaller {
	return KubernetesInstaller{Settings, Kube, Cfg}
}

func (r KubernetesInstaller) CountActiveJobs(ctx context.Context) (int, error) {
	nsList, err := (*r.Kube).ListNamespaces(ctx)
	if err != nil {
		return 0, err
	}
	total := 0
	for _, ns := range nsList.Items {
		if !strings.HasPrefix(ns.Name, r.Cfg.NamespacePrefix) {
			continue
		}
		jobs, err := (*r.Kube).List(ctx, v1.ListOptions{}, ns.Name)
		if err != nil {
			return 0, err
		}
		for _, j := range jobs.Items {
			if IsActiveJob(&j) {
				total++
			}
		}
	}
	return total, nil
}

func (r KubernetesInstaller) DoInstallOrUpgrade(ctx context.Context, ns string, values map[string]any, name string) error {
	chart, err := loader.Load(r.Cfg.ChartPath)
	if err != nil {
		return err
	}

	cfg := new(action.Configuration)

	if err := cfg.Init(r.Settings.RESTClientGetter(), ns, "secrets", log.Printf); err != nil {
		return err
	}

	log.Printf("Overriding values with %v", values)

	log.Printf("Installing helm chart with values %v", values)

	// create (or reuse) namespace
	if err := (*r.Kube).EnsureNamespace(ctx, ns); err != nil {
		return err
	}

	ins := action.NewInstall(cfg)
	ins.ReleaseName = name
	ins.Namespace = ns
	ins.CreateNamespace = false
	ins.Wait = true
	ins.Timeout = r.Cfg.ReleaseTimeout

	// if release exists, do Upgrade instead
	if _, err := cfg.Releases.Last(name); err == nil {
		u := action.NewUpgrade(cfg)
		u.Namespace = ns
		u.Wait = true
		u.Timeout = r.Cfg.ReleaseTimeout
		_, err = u.Run(name, chart, values)
		return err
	}

	_, err = ins.Run(chart, values)
	return err
}

func IsActiveJob(j *batchv1.Job) bool {
	if j.Status.Succeeded > 0 {
		return false
	}
	// terminal failed
	if j.Status.Failed > 0 && j.Status.Active == 0 {
		return false
	}
	// pending, starting, or running
	return true
}
