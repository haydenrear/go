package config

import (
	"context"
	"log"
	"os"
	"time"

	configLib "github.com/haydenrear/lib"
	"github.com/haydenrear/orchestrator/internal/events"
)

type HelmConfig struct {
	Kubeconfig        string        `env:"KUBE_CONFIG`
	ChartPath         string        `env:"DB_PORT"`
	KafkaBrokers      []string      `env:"KAFKA_BROKERS"`
	KafkaGroup        string        `env:"KAFKA_GROUP"`
	KafkaTopic        string        `env:"KAFKA_TOPIC"`
	WorkerConcurrency int           `env:"WORKER_CONCURRENCY"`
	ReleaseTimeout    time.Duration `env:"RELEASE_TIMEOUT"`
}

func (cfg HelmConfig) toConfig() RunnerConfig {
	return RunnerConfig{
		Kubeconfig:        cfg.Kubeconfig,
		ChartPath:         cfg.ChartPath,
		WorkerConcurrency: cfg.WorkerConcurrency,
		ReleaseTimeout:    cfg.ReleaseTimeout,
	}
}

type RunnerConfig struct {
	Kubeconfig        string
	ChartPath         string
	WorkerConcurrency int
	ReleaseTimeout    time.Duration
	NamespacePrefix   string
	ScanInterval      time.Duration
	MaxActiveJobs     int
	HelmConfig        *HelmConfig
}

type KafkaConfig struct {
	Brokers       []string
	Group         string
	Topic         string
	MaxInFlight   int
	CommitOnStart bool
	Handlers      func(ctx context.Context, ev events.IndexEvent) error
	RunnerConfig  *RunnerConfig
	HelmConfig    *HelmConfig
}

// JanitorConfig controls how the cleanup loop behaves.
type JanitorConfig struct {

	// Consider jobs older than this TTL as expired if not finished (Succeeded or terminal Failed)
	TTL time.Duration
	// How often to scan for expired jobs
	ScanInterval time.Duration
	// If true, delete the namespace after uninstalling the Helm release
	DeleteNamespace bool
	// Optional: namespace prefix for job runs (default "jobs-")
	NamespacePrefix string
	// Optional: label key that carries the runID (default "runID")
	RunIDLabel string
	HelmConfig *HelmConfig
}

func (jc *JanitorConfig) Normalize() {
	if jc.ScanInterval <= 0 {
		jc.ScanInterval = 30 * time.Second
	}
	if jc.TTL <= 0 {
		jc.TTL = 30 * time.Minute
	}
	if jc.NamespacePrefix == "" {
		jc.NamespacePrefix = "jobs-"
	}
	if jc.RunIDLabel == "" {
		jc.RunIDLabel = "runID"
	}
}

// NewHelmConfig creates a HelmConfig by loading from environment
// This constructor is used by go-ioc for dependency injection
func NewHelmConfig() *HelmConfig {
	return LoadConfig()
}

func LoadConfig() *HelmConfig {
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

	return &h
}

// NewRunnerConfig converts HelmConfig to helmrunner.RunnerConfig
// This constructor is used by go-ioc to provide helmrunner.RunnerConfig
func NewRunnerConfig(cfg *HelmConfig) *RunnerConfig {
	return &RunnerConfig{
		Kubeconfig:        cfg.Kubeconfig,
		ChartPath:         cfg.ChartPath,
		WorkerConcurrency: cfg.WorkerConcurrency,
		ReleaseTimeout:    cfg.ReleaseTimeout,
		HelmConfig:        cfg,
		MaxActiveJobs:     10,
		ScanInterval:      3 * time.Second,
	}
}

// NewJanitorConfig creates a JanitorConfig with sensible defaults
// This constructor is used by go-ioc for dependency injection
func NewJanitorConfig(cfg *HelmConfig) *JanitorConfig {
	return &JanitorConfig{
		TTL:             1 * time.Hour,
		ScanInterval:    1 * time.Minute,
		DeleteNamespace: true,
		NamespacePrefix: "jobs-",
		RunIDLabel:      "runID",
		HelmConfig:      cfg,
	}
}

// NewKafkaConfig creates a Kafka config from HelmConfig
// This constructor is used by go-ioc for dependency injection
func NewKafkaConfig(runnerConfig *RunnerConfig, helmCfg *HelmConfig) *KafkaConfig {
	return &KafkaConfig{
		Brokers:       helmCfg.KafkaBrokers,
		Group:         helmCfg.KafkaGroup,
		Topic:         helmCfg.KafkaTopic,
		MaxInFlight:   helmCfg.WorkerConcurrency,
		CommitOnStart: false,
		RunnerConfig:  runnerConfig,
		HelmConfig:    helmCfg,
	}
}
