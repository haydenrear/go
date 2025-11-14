package orchestrator

import (
	"context"
	"log"
	"os"
	"testing"

	"github.com/haydenrear/orchestrator/inject"
	"github.com/haydenrear/orchestrator/internal/config"
	"github.com/haydenrear/orchestrator/internal/events"
	"github.com/haydenrear/orchestrator/internal/helm_client"
	"github.com/haydenrear/orchestrator/internal/helmrunner"
	"github.com/haydenrear/orchestrator/internal/installer"
	"github.com/haydenrear/orchestrator/internal/kubernetes_client"
	"helm.sh/helm/v3/pkg/release"
	v3 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestLodConfig(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")
	out := config.LoadConfig()
	f, err := os.ReadFile(out.Kubeconfig)

	if err != nil {
		log.Fatalf("Failed to read kube config %v", err)
	}
	if f == nil {
		log.Fatalf("Failed to read kube config")
	}
}

func TestHelmJobDeploy(t *testing.T) {
	testItem, _ := inject.MockTest()

	log.Printf("%v", testItem)

	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	h, err := inject.MockInitializeRunner()

	if err != nil {
		t.Fatalf("Failed to run")
	}
	mockApp, _ := inject.InitializeMockApp()

	kubeClient := mockApp.Runner.Kube

	namespaceList := func() (*v3.NamespaceList, error) {
		return &v3.NamespaceList{}, nil
	}

	client := kubeClient.(*kubernetes_client.MockKubernetesClient)

	client.NamespaceList = namespaceList

	h.HandleEvent(context.Background(), events.SourcesAssignedEvent{"run-id", "a-path", "coords"})

	counter := 0

	mockApp.Runner.HelmClient.(*helm_client.MockHelmClient).ReleaseStatus = func() (release.Status, bool, error) {
		return release.StatusUninstalled, false, nil
	}

	mockApp.Runner.Installer.(*installer.NoOpInstaller).ActiveJobs = func() int {
		counter += 1

		if counter == 1 || counter == 2 {
			return 100
		}

		return 8
	}

	err = h.HandleEvent(context.Background(), events.SourcesAssignedEvent{"run-id", "a-path", "coords"})

	if err != nil {
		log.Fatalf("Did not do anything with the event %v!", err)
	}

	if counter != 4 {
		t.Fatalf("Did not call expected number of times!")
	}

}

func setNamespaceResult(counter int, client *kubernetes_client.MockKubernetesClient) int {
	namespaceListCantAddYet := func() (*v3.NamespaceList, error) {
		counter += 1
		if counter == 1 {
			return &v3.NamespaceList{
				TypeMeta: metav1.TypeMeta{},
				ListMeta: metav1.ListMeta{},
				Items:    createNamespace(100),
			}, nil
		}

		if counter == 2 {
			return &v3.NamespaceList{
				TypeMeta: metav1.TypeMeta{},
				ListMeta: metav1.ListMeta{},
				Items:    createNamespace(50),
			}, nil
		}

		return &v3.NamespaceList{
			TypeMeta: metav1.TypeMeta{},
			ListMeta: metav1.ListMeta{},
			Items:    nil,
		}, nil
	}

	client.NamespaceList = namespaceListCantAddYet
	return counter
}

func createNamespace(number int) []v3.Namespace {
	out := make([]v3.Namespace, number)
	for i := range number {
		out[i] = v3.Namespace{
			TypeMeta:   metav1.TypeMeta{},
			ObjectMeta: metav1.ObjectMeta{},
			Spec:       v3.NamespaceSpec{},
			Status:     v3.NamespaceStatus{},
		}
	}

	return out
}

func TestMerge(t *testing.T) {

	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")
	cfg := config.LoadConfig()

	vals := helmrunner.DoReplaceFrom(events.SourcesAssignedEvent{"third", "third", "third"}, cfg.ChartPath)

	log.Printf("Found merged %v", vals)

	name := vals["jobs"].([]any)[0].(map[string]any)["name"]
	log.Printf("%v is name", name)

	if name != "third" {
		t.Fatalf("Failed to overwrite first %s.", name)
	}

	cell := vals["jobs"].([]any)[0].(map[string]any)["cell"]
	log.Printf("%v is name", cell)

	if cell != "third" {
		t.Fatalf("Failed to overwrite first %s.", cell)
	}

	a := vals["jobs"].([]any)[0].(map[string]any)["env"].([]any)

	if a[2].(map[string]any)["value"] != "third" {
		t.Fatalf("Failed to overwrite first.")
	}
}
