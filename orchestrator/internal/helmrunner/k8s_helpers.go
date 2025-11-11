package helmrunner

import (
	"context"
	"k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
)

func ensureNamespace(ctx context.Context, cl *kubernetes.Clientset, ns string) error {
	_, err := cl.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
	if err == nil {
		return nil
	}
	_, err = cl.CoreV1().Namespaces().Create(ctx, &v1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{})
	return err
}

func deleteNamespace(ctx context.Context, cl *kubernetes.Clientset, ns string) error {
	return cl.CoreV1().Namespaces().Delete(ctx, ns, metav1.DeleteOptions{})
}
