package kubernetes_client

import (
	"context"

	v2 "k8s.io/api/batch/v1"
	v3 "k8s.io/api/core/v1"
	v1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

// KubernetesClient defines the interface for Kubernetes operations
type KubernetesClient interface {
	List(ctx context.Context, opts v1.ListOptions, namespace string) (*v2.JobList, error)
	EnsureNamespace(ctx context.Context, ns string) error
	DeleteNamespace(ctx context.Context, ns string) error
	ListNamespaces(ctx context.Context) (*v3.NamespaceList, error)
}

// RealKubernetesClient implements KubernetesClient with real Kubernetes API calls
type RealKubernetesClient struct {
	Kube *KubernetesClientSet
}

func NewRealKubernetesClient() RealKubernetesClient {
	return RealKubernetesClient{}
}

type KubernetesClientSet struct {
	kubernetes.Clientset
}

func (k RealKubernetesClient) List(ctx context.Context, opts v1.ListOptions, namespace string) (*v2.JobList, error) {
	return k.Kube.BatchV1().Jobs(namespace).List(ctx, opts)
}

func (k RealKubernetesClient) EnsureNamespace(ctx context.Context, ns string) error {
	_, err := k.Kube.CoreV1().Namespaces().Get(ctx, ns, v1.GetOptions{})
	if err == nil {
		return nil
	}
	_, err = k.Kube.CoreV1().Namespaces().Create(ctx, &v3.Namespace{ObjectMeta: v1.ObjectMeta{Name: ns}}, v1.CreateOptions{})
	return err
}

func (k RealKubernetesClient) DeleteNamespace(ctx context.Context, ns string) error {
	return k.Kube.CoreV1().Namespaces().Delete(ctx, ns, v1.DeleteOptions{})
}

func (k RealKubernetesClient) ListNamespaces(ctx context.Context) (*v3.NamespaceList, error) {
	return k.Kube.CoreV1().Namespaces().List(ctx, v1.ListOptions{})
}

type MockKubernetesClient struct {
	NamespaceList     func() (*v3.NamespaceList, error)
	ListJobsFn        func(ctx context.Context, opts v1.ListOptions, namespace string) (*v2.JobList, error)
	DeleteNamespaceFn func(ctx context.Context, ns string) error
	DeletedNamespaces []string
}

func (k MockKubernetesClient) List(ctx context.Context, opts v1.ListOptions, namespace string) (*v2.JobList, error) {
	if k.ListJobsFn != nil {
		return k.ListJobsFn(ctx, opts, namespace)
	}
	return &v2.JobList{
		TypeMeta: v1.TypeMeta{},
		ListMeta: v1.ListMeta{},
		Items:    []v2.Job{},
	}, nil
}

func (k MockKubernetesClient) EnsureNamespace(ctx context.Context, ns string) error {
	return nil
}

func (k *MockKubernetesClient) DeleteNamespace(ctx context.Context, ns string) error {
	if k.DeletedNamespaces == nil {
		k.DeletedNamespaces = []string{}
	}
	k.DeletedNamespaces = append(k.DeletedNamespaces, ns)

	if k.DeleteNamespaceFn != nil {
		return k.DeleteNamespaceFn(ctx, ns)
	}
	return nil
}

func (k MockKubernetesClient) ListNamespaces(ctx context.Context) (*v3.NamespaceList, error) {
	return k.NamespaceList()
}
