package orchestrator

import (
	"context"
	"log"
	"os"
	"time"

	configLib "github.com/haydenrear/lib"
	helmrunner "github.com/haydenrear/orchestrator/internal/helmrunner"
	kafka "github.com/haydenrear/orchestrator/internal/kafka"
	"github.com/haydenrear/orchestrator/internal/orchestrator"
)

type HelmConfig struct {
	Kubeconfig        string
	ChartPath         string
	KafkaBrokers      []string
	KafkaGroup        string
	KafkaTopic        string
	WorkerConcurrency int
	ReleaseTimeout    time.Duration
}

func (cfg HelmConfig) toConfig() helmrunner.Config {
	return helmrunner.Config{
		Kubeconfig:        cfg.Kubeconfig,
		ChartPath:         cfg.ChartPath,
		WorkerConcurrency: cfg.WorkerConcurrency,
		ReleaseTimeout:    cfg.ReleaseTimeout,
	}
}

func main() {

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	cfg := loadConfig()

	h, err := helmrunner.New(ctx, helmrunner.Config{
		Kubeconfig:        cfg.Kubeconfig,
		ChartPath:         cfg.ChartPath,
		WorkerConcurrency: cfg.WorkerConcurrency,
		ReleaseTimeout:    cfg.ReleaseTimeout,
	})
	if err != nil {
		log.Fatalf("helm init: %v", err)
	}
	defer h.Close()

	stopJanitor := h.StartJanitor(ctx, helmrunner.JanitorConfig{
		TTL:             1 * time.Hour, // expire jobs older than 1h
		ScanInterval:    1 * time.Minute,
		DeleteNamespace: true,
		NamespacePrefix: "jobs-",
		RunIDLabel:      "runID",
	})
	defer stopJanitor()

	orch := orchestrator.NewOrchestrator(h)

	// Kafka consumer wires messages into orchestrator
	consumer, err := kafka.NewConsumer(kafka.Config{
		Brokers:       cfg.KafkaBrokers,
		Group:         cfg.KafkaGroup,
		Topic:         cfg.KafkaTopic,
		MaxInFlight:   cfg.WorkerConcurrency,
		CommitOnStart: false,
		Handlers:      orch.Dispatch,
	})

	if err != nil {
		log.Fatalf("kafka: %v", err)
	}
	defer consumer.Close()

	log.Printf("orchestrator up: topic=%s group=%s", cfg.KafkaTopic, cfg.KafkaGroup)
	if err := consumer.Run(ctx); err != nil {
		log.Printf("consumer stopped: %v", err)
	}
}

// very basic env config
func loadConfig() HelmConfig {
	configFile := os.Getenv("ORCHESTRATOR_CONFIG")

	if configFile == "" {
		configFile = "resources/orchestrator.toml"
	}

	h := HelmConfig{}
	err := configLib.LoadConfig(configFile, &h)
	if err != nil {
		log.Fatalf("Failed to initialize configuration properties: %v", err)
	}

	log.Printf("Found config %v %v", h.ReleaseTimeout, h.KafkaBrokers)

	return h
}
