package orchestrator

import (
	"context"
	"log"
	"os"
	"testing"

	"github.com/haydenrear/orchestrator/inject"
	"github.com/haydenrear/orchestrator/internal/config"
	"github.com/haydenrear/orchestrator/internal/events"
	"github.com/haydenrear/orchestrator/internal/helmrunner"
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

	h.HandleEvent(context.Background(), events.SourcesAssignedEvent{"run-id", "a-path", "coords"})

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
