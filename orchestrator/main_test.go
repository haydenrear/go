package orchestrator

import (
	"container/list"
	"context"
	"log"
	"os"
	"testing"
	"time"

	configLib "github.com/haydenrear/lib"

	"github.com/haydenrear/orchestrator/internal/events"
	"github.com/haydenrear/orchestrator/internal/helmrunner"
)

type AnotherConfig struct {
	HelmConfigItem    HelmConfig
	Kubeconfig        string        `env:"KUBE_CONFIG`
	ChartPath         string        `env:"DB_PORT"`
	KafkaBrokers      []string      `env:"KAFKA_BROKERS"`
	KafkaGroup        string        `env:"KAFKA_GROUP"`
	KafkaTopic        string        `env:"KAFKA_TOPIC"`
	WorkerConcurrency int           `env:"WORKER_CONCURRENCY"`
	ReleaseTimeout    time.Duration `env:"RELEASE_TIMEOUT"`
}

func tryLoad() AnotherConfig {
	h := AnotherConfig{}
	err := configLib.LoadConfig("", &h)
	if err != nil {
		log.Fatalf("Failed to initialize configuration properties: %v", err)
	}

	log.Printf("Found config %v %v", h.ReleaseTimeout, h.KafkaBrokers)

	return h
}

func TestLoadConfig(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/does-not-exist")
	os.Setenv("KAFKA_BROKERS", "localhost:9097")
	os.Setenv("RELEASE_TIMEOUT", "3h")
	out := loadConfig()

	if out.KafkaBrokers[0] != "localhost:9097" {
		t.Fatalf("Was set to the wrong thing!")
	}

	log.Printf("%v", out)
	another := tryLoad()
	log.Printf("%v", another)
	if another.KafkaBrokers[0] != "localhost:9097" {
		t.Fatalf("Was set to the wrong thing!")
	}
	if another.HelmConfigItem.KafkaBrokers[0] != "localhost:9097" {
		t.Fatalf("Was set to the wrong thing!")
	}

}

func TestLodConfig(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")
	out := loadConfig()
	f, err := os.ReadFile(out.Kubeconfig)

	if err != nil {
		log.Fatalf("Failed to read kube config %v", err)
	}
	if f == nil {
		log.Fatalf("Failed to read kube config")
	}
}

func TestHelmJobDeploy(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")

	cfg := loadConfig()

	h, err := helmrunner.New(context.Background(), helmrunner.Config{
		Kubeconfig:        cfg.Kubeconfig,
		ChartPath:         cfg.ChartPath,
		WorkerConcurrency: cfg.WorkerConcurrency,
		ReleaseTimeout:    cfg.ReleaseTimeout,
	})

	if err != nil {
		t.Fatalf("Failed to run")
	}

	h.HandleEvent(context.Background(), events.SourcesAssignedEvent{"run-id", "a-path", "coords"})

}

func TestMerge(t *testing.T) {

	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")
	cfg := loadConfig()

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

func TestHelmInstaller(t *testing.T) {
	os.Setenv("ORCHESTRATOR_CONFIG", "/Users/hayde/IdeaProjects/commit-diff-context-parent/go/resources/orchestrator.toml")
	background := context.Background()
	cfg := loadConfig()
	installer := helmrunner.NoOpInstaller{MockItems: new(list.List)}
	newInstaller, err := helmrunner.NewFromInstaller(
		background,
		cfg.toConfig(),
		installer)

	if err != nil {
		t.Fatalf("Received error %v", err)
	}

	sourcesAssigned := newInstaller.HandleEvent(background, events.SourcesAssignedEvent{
		Path:        "",
		Coordinates: "",
		RunID:       "hello!",
	})

	if sourcesAssigned != nil {
		t.Fatalf("Sources assigned was nil %v.", sourcesAssigned)
	}
	if installer.MockItems.Len() == 0 {
		t.Fatalf("No mock items added - no deployment.")
	}

}
