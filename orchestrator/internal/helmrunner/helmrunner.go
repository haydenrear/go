package helmrunner

import (
	"context"
	"errors"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"time"

	"dario.cat/mergo"
	"github.com/haydenrear/orchestrator/internal/events"
	"go.yaml.in/yaml/v3"
	"k8s.io/api/core/v1"

	"helm.sh/helm/v3/pkg/action"
	"helm.sh/helm/v3/pkg/cli"
	"helm.sh/helm/v3/pkg/release"
	batchv1 "k8s.io/api/batch/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/selection"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
)

type Config struct {
	Kubeconfig        string
	ChartPath         string
	WorkerConcurrency int
	ReleaseTimeout    time.Duration
	NamespacePrefix   string
	ScanInterval      time.Duration
	MaxActiveJobs     int
}

type Client interface {
	List(ctx context.Context, opts metav1.ListOptions, namespace string) (*batchv1.JobList, error)
	EnsureNamespace(ctx context.Context, ns string) error
	DeleteNamespace(ctx context.Context, ns string) error
}

func (k KubernetesClient) List(ctx context.Context, opts metav1.ListOptions, namespace string) (*batchv1.JobList, error) {
	return k.kube.BatchV1().Jobs(namespace).List(ctx, opts)
}

func (k KubernetesClient) EnsureNamespace(ctx context.Context, ns string) error {
	_, err := k.kube.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if err == nil {
		return nil
	}
	_, err = k.kube.CoreV1().Namespaces().Create(ctx, &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	return err
}

func (k KubernetesClient) DeleteNamespace(ctx context.Context, ns string) error {
	return k.kube.CoreV1().Namespaces().Delete(ctx, ns, metav1.DeleteOptions{})
}

func (k KubernetesClient) ListNamespaces(ctx context.Context) (*v1.NamespaceList, error) {
	return k.kube.CoreV1().Namespaces().List(ctx, metav1.ListOptions{})
}

type KubernetesClient struct {
	kube *kubernetes.Clientset
}

type Locker interface {
	Acquire(ctx context.Context) error
	Release(ctx context.Context) error
}

type Runner struct {
	cfg       Config
	pool      chan struct{}
	kube      KubernetesClient
	chartPath string
	settings  *cli.EnvSettings
	capMu     Locker
	installer Installer
}

func NewFromInstaller(ctx context.Context, cfg Config, newInstaller Installer) (*Runner, error) {
	var rc *rest.Config
	var err error
	if cfg.Kubeconfig != "" {
		rc, err = clientcmd.BuildConfigFromFlags("", cfg.Kubeconfig)
	} else {
		rc, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("kubeconfig: %w", err)
	}

	kube, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, fmt.Errorf("kube client: %w", err)
	}

	settings := cli.New()
	settings.KubeConfig = cfg.Kubeconfig

	if cfg.WorkerConcurrency <= 0 {
		cfg.WorkerConcurrency = 4
	}
	k := KubernetesClient{kube}
	return &Runner{
		cfg:       cfg,
		pool:      make(chan struct{}, cfg.WorkerConcurrency),
		kube:      k,
		chartPath: cfg.ChartPath,
		settings:  settings,
		installer: newInstaller,
	}, nil
}

func New(ctx context.Context, cfg Config) (*Runner, error) {
	var rc *rest.Config
	var err error
	if cfg.Kubeconfig != "" {
		rc, err = clientcmd.BuildConfigFromFlags("", cfg.Kubeconfig)
	} else {
		rc, err = rest.InClusterConfig()
	}
	if err != nil {
		return nil, fmt.Errorf("kubeconfig: %w", err)
	}

	kube, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, fmt.Errorf("kube client: %w", err)
	}

	settings := cli.New()
	settings.KubeConfig = cfg.Kubeconfig

	if cfg.WorkerConcurrency <= 0 {
		cfg.WorkerConcurrency = 4
	}
	k := KubernetesClient{kube}
	return &Runner{
		cfg:       cfg,
		pool:      make(chan struct{}, cfg.WorkerConcurrency),
		kube:      k,
		chartPath: cfg.ChartPath,
		settings:  settings,
		installer: KubernetesInstaller{k, cfg.ChartPath, settings, cfg},
	}, nil
}

func (r *Runner) Close() {}

// Release/namespace naming helpers — keep consistent with HandleEvent.
func releaseNameFor(runID string) string { return fmt.Sprintf("job-%s", runID) }
func namespaceFor(runID string) string   { return fmt.Sprintf("jobs-%s", runID) }

type UninstallEvent struct {
	RunId       string
	DoUninstall bool
}

// CleanupRun uninstalls the job release for a runID, and optionally deletes the namespace.
// It is safe to call repeatedly (idempotent-ish): missing release/ns is tolerated.
func (r *Runner) CleanupRun(ctx context.Context, runID UninstallEvent, deleteNS bool) error {

	if !runID.DoUninstall {
		return nil
	}

	ns := namespaceFor(runID.RunId)
	name := releaseNameFor(runID.RunId)

	// Only uninstall if it exists.
	if status, exists, err := r.releaseStatus(ctx, ns, name); err != nil {
		return err
	} else if exists {
		log.Printf("cleanup: uninstalling release %s in %s (status=%s)", name, ns, status)
		if err := r.uninstall(ctx, ns, name); err != nil {
			return err
		}
	}

	if deleteNS {
		log.Printf("Deleting namespace %s", ns)
		if err := r.kube.DeleteNamespace(ctx, ns); err != nil {
			// Namespace might already be gone; log and continue.
			log.Printf("cleanup: delete namespace %s: %v", ns, err)
		}
	}
	return nil
}

// Optional: a convenience that checks if a job/release is still active.
func (r *Runner) IsActive(ctx context.Context, runID string) (bool, error) {
	ns := namespaceFor(runID)
	name := releaseNameFor(runID)
	if st, exists, err := r.releaseStatus(ctx, ns, name); err != nil {
		return false, err
	} else if !exists {
		return false, nil
	} else {
		switch st {
		case release.StatusDeployed, release.StatusPendingInstall, release.StatusPendingUpgrade:
			return true, nil
		default:
			return false, nil
		}
	}
}

// HandleEvent maps Kafka event -> Helm install/monitor/uninstall
func (r *Runner) HandleEvent(ctx context.Context, ev events.SourcesAssignedEvent) error {
	select {
	case r.pool <- struct{}{}:
	default:
		return errors.New("backpressure: workers busy")
	}
	defer func() { <-r.pool }()

	ns := fmt.Sprintf("jobs-%s", ev.RunID)
	releaseName := fmt.Sprintf("job-%s", ev.RunID)

	// idempotency: if release already exists and job finished, quick exit
	st, exists, err := r.releaseStatus(ctx, ns, releaseName)
	if err != nil {
		return err
	}
	if exists && (st == release.StatusDeployed || st == release.StatusPendingUpgrade) {
		log.Printf("release exists; checking job completion runID=%s", ev.RunID)
		return nil
		//if done, _, _ := r.waitForJob(ctx, ns, ev.RunID, 5*time.Second, 0); done {
		//	// uninstall and return
		//	_ = r.uninstall(ctx, ns, releaseName)
		//	return nil
		//}
	}

	vals := DoReplaceFrom(ev, r.chartPath)

	if err := r.installOrUpgrade(ctx, ns, releaseName, vals); err != nil {
		return fmt.Errorf("helm install: %w", err)
	}

	log.Printf("Kicked off job with runID=%s", ev.RunID)
	return nil
}

func DoReplaceFrom(ev events.SourcesAssignedEvent, r string) map[string]any {
	// install/upgrade chart
	vals := map[string]any{
		"jobs": []any{
			map[string]any{
				"name": ev.Coordinates,
				"cell": ev.Coordinates,
				"env": []any{
					map[string]any{
						"name":  "SPRING_PROFILES_ACTIVE",
						"value": "prod,kafka",
					},
					map[string]any{
						"name":  "KEY_PATH",
						"value": "/etc/tls-certs",
					},
					map[string]any{
						"name":  "SOURCES_ASSIGNED_PATH",
						"value": ev.Path,
					},
					map[string]any{
						"name":  "SOURCES_ASSIGNED_COORDINATES",
						"value": ev.Coordinates,
					},
					map[string]any{
						"name":  "SOURCES_ASSIGNED_RUN_ID",
						"value": ev.RunID,
					},
				},
			},
		}}

	var valuesFile = filepath.Join(r, "values.yaml")
	vals = DoMerge(valuesFile, vals)
	return vals

}

func loadValuesFile(path string) (map[string]any, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var vals map[string]any
	if err := yaml.Unmarshal(data, &vals); err != nil {
		return nil, err
	}
	return vals, nil
}

func (r *Runner) installOrUpgrade(ctx context.Context, ns, name string, values map[string]any) error {
	// Serialize the admission section in THIS process
	f := func(context.Context) error {
		log.Printf("Performing install or upgrade for %s-%s", ns, name)
		return r.doInstallOrUpgrade(ctx, ns, values, name)
	}

	if err := r.waitForRoomThen(ctx, r.cfg.MaxActiveJobs, f); err != nil {
		// If context canceled while waiting, bubble up so Kafka redelivers.
		return err
	}

	return nil

}

func (r *Runner) doInstallOrUpgrade(context context.Context, ns string, values map[string]any, name string) error {
	return r.installer.doInstallOrUpgrade(context, ns, values, name)
}

func DoMerge(valuesFile string, values map[string]any) map[string]any {
	if existing, err := loadValuesFile(valuesFile); err == nil {

		vErr := mergo.Merge(&existing, values, mergo.WithSliceDeepCopy)

		if vErr != nil {
			log.Printf("Failed to merge values %v, %v", values, existing)
		}

		values = existing
	} else {
		log.Printf("Could not find values.yaml file.")
	}
	return values
}

func (r *Runner) uninstall(ctx context.Context, ns, name string) error {
	cfg := new(action.Configuration)
	if err := cfg.Init(r.settings.RESTClientGetter(), ns, "secrets", log.Printf); err != nil {
		return err
	}
	un := action.NewUninstall(cfg)
	un.Wait = true
	_, err := un.Run(name)
	return err
}

func (r *Runner) releaseStatus(ctx context.Context, ns, name string) (release.Status, bool, error) {
	cfg := new(action.Configuration)
	if err := cfg.Init(r.settings.RESTClientGetter(), ns, "secrets", log.Printf); err != nil {
		return "", false, err
	}
	rel, err := action.NewGet(cfg).Run(name)
	if err != nil {
		return "", false, nil
	}
	return rel.Info.Status, true, nil
}

// waitForJob watches for a Job with label runID=<runID>, name defaults to "work" in your chart
func (r *Runner) waitForJob(ctx context.Context, ns, runID string, pollEvery time.Duration, timeout time.Duration) (done bool, failed bool, err error) {
	ctx, cancel := withOptionalTimeout(ctx, timeout)
	defer cancel()
	req, _ := labels.NewRequirement("runID", selection.Equals, []string{runID})
	sel := labels.NewSelector().Add(*req)

	for {
		select {
		case <-ctx.Done():
			return false, false, nil
		default:
		}
		jobs, err := r.kube.List(ctx, metav1.ListOptions{LabelSelector: sel.String()}, ns)
		if err != nil {
			return false, false, err
		}
		for _, j := range jobs.Items {
			if j.Status.Succeeded > 0 {
				return true, false, nil
			}
			if j.Status.Failed > 0 && j.Status.Active == 0 {
				return false, true, nil
			}
		}
		time.Sleep(pollEvery)
	}
}

func withOptionalTimeout(parent context.Context, d time.Duration) (context.Context, context.CancelFunc) {
	if d <= 0 {
		return context.WithCancel(parent)
	}
	return context.WithTimeout(parent, d)
}
