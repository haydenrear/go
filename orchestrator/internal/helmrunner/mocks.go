package helmrunner

import (
	"context"
	"log"

	"helm.sh/helm/v3/pkg/cli"
	"helm.sh/helm/v3/pkg/release"
	batchv1 "k8s.io/api/batch/v1"
	v1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// MockKubernetesClient is a mock implementation of KubernetesClient for testing
type MockKubernetesClient struct {
	ListFunc             func(ctx context.Context, opts metav1.ListOptions, namespace string) (*batchv1.JobList, error)
	EnsureNamespaceFunc  func(ctx context.Context, ns string) error
	DeleteNamespaceFunc  func(ctx context.Context, ns string) error
	ListNamespacesFunc   func(ctx context.Context) (*v1.NamespaceList, error)
	ListCallCount        int
	EnsureNamespaceCount int
	DeleteNamespaceCount int
	ListNamespacesCount  int
}

// NewMockKubernetesClient creates a new MockKubernetesClient with default behavior
func NewMockKubernetesClient() *MockKubernetesClient {
	return &MockKubernetesClient{}
}

func (m *MockKubernetesClient) List(ctx context.Context, opts metav1.ListOptions, namespace string) (*batchv1.JobList, error) {
	m.ListCallCount++
	if m.ListFunc != nil {
		return m.ListFunc(ctx, opts, namespace)
	}
	return &batchv1.JobList{}, nil
}

func (m *MockKubernetesClient) EnsureNamespace(ctx context.Context, ns string) error {
	m.EnsureNamespaceCount++
	if m.EnsureNamespaceFunc != nil {
		return m.EnsureNamespaceFunc(ctx, ns)
	}
	return nil
}

func (m *MockKubernetesClient) DeleteNamespace(ctx context.Context, ns string) error {
	m.DeleteNamespaceCount++
	if m.DeleteNamespaceFunc != nil {
		return m.DeleteNamespaceFunc(ctx, ns)
	}
	return nil
}

func (m *MockKubernetesClient) ListNamespaces(ctx context.Context) (*v1.NamespaceList, error) {
	m.ListNamespacesCount++
	if m.ListNamespacesFunc != nil {
		return m.ListNamespacesFunc(ctx)
	}
	return &v1.NamespaceList{}, nil
}

// MockHelmClient is a mock implementation of HelmClient for testing
type MockHelmClient struct {
	GetReleaseStatusFunc  func(ctx context.Context, settings *cli.EnvSettings, ns, name string) (release.Status, bool, error)
	UninstallReleaseFunc  func(ctx context.Context, settings *cli.EnvSettings, ns, name string) error
	GetReleaseStatusCount int
	UninstallReleaseCount int
}

// NewMockHelmClient creates a new MockHelmClient with default behavior
func NewMockHelmClient() *MockHelmClient {
	return &MockHelmClient{}
}

func (m *MockHelmClient) GetReleaseStatus(ctx context.Context, settings *cli.EnvSettings, ns, name string) (release.Status, bool, error) {
	m.GetReleaseStatusCount++
	if m.GetReleaseStatusFunc != nil {
		return m.GetReleaseStatusFunc(ctx, settings, ns, name)
	}
	return release.StatusDeployed, true, nil
}

func (m *MockHelmClient) UninstallRelease(ctx context.Context, settings *cli.EnvSettings, ns, name string) error {
	m.UninstallReleaseCount++
	if m.UninstallReleaseFunc != nil {
		return m.UninstallReleaseFunc(ctx, settings, ns, name)
	}
	log.Printf("Mock: uninstalled release %s in %s", name, ns)
	return nil
}

// MockInstaller is a mock implementation of Installer for testing
type MockInstaller struct {
	DoInstallOrUpgradeFunc  func(ctx context.Context, ns string, values map[string]any, name string) error
	CountActiveJobsFunc     func(ctx context.Context) (int, error)
	DoInstallOrUpgradeCount int
	CountActiveJobsCount    int
	InstalledReleases       []string
}

// NewMockInstaller creates a new MockInstaller with default behavior
func NewMockInstaller() *MockInstaller {
	return &MockInstaller{
		InstalledReleases: make([]string, 0),
	}
}

func (m *MockInstaller) DoInstallOrUpgrade(ctx context.Context, ns string, values map[string]any, name string) error {
	m.DoInstallOrUpgradeCount++
	m.InstalledReleases = append(m.InstalledReleases, name)
	if m.DoInstallOrUpgradeFunc != nil {
		return m.DoInstallOrUpgradeFunc(ctx, ns, values, name)
	}
	log.Printf("Mock: installed release %s in %s", name, ns)
	return nil
}

func (m *MockInstaller) CountActiveJobs(ctx context.Context) (int, error) {
	m.CountActiveJobsCount++
	if m.CountActiveJobsFunc != nil {
		return m.CountActiveJobsFunc(ctx)
	}
	return 0, nil
}
