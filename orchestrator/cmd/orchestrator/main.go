package main

import (
	"context"
	helmrunner "github.com/haydenrear/orchestrator/internal/helmrunner"
	kafka "github.com/haydenrear/orchestrator/internal/kafka"
	"log"
	"os"
	"strconv"
	"strings"
	"time"
)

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

	// Kafka consumer wires messages into orchestrator
	consumer, err := kafka.NewConsumer(kafka.Config{
		Brokers:       cfg.KafkaBrokers,
		Group:         cfg.KafkaGroup,
		Topic:         cfg.KafkaTopic,
		MaxInFlight:   cfg.WorkerConcurrency,
		CommitOnStart: false,
		OnMessage: func(ctx context.Context, ev kafka.Event) error {
			// Map event -> per-job Helm install
			return h.HandleEvent(ctx, ev)
		},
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
func loadConfig() struct {
	Kubeconfig        string
	ChartPath         string
	KafkaBrokers      []string
	KafkaGroup        string
	KafkaTopic        string
	WorkerConcurrency int
	ReleaseTimeout    time.Duration
} {
	c := struct {
		Kubeconfig        string
		ChartPath         string
		KafkaBrokers      []string
		KafkaGroup        string
		KafkaTopic        string
		WorkerConcurrency int
		ReleaseTimeout    time.Duration
	}{}
	c.Kubeconfig = os.Getenv("KUBECONFIG")
	c.ChartPath = envOr("CHART_PATH", "./charts/index-run")
	c.KafkaBrokers = splitComma(envOr("KAFKA_BROKERS", "localhost:9092"))
	c.KafkaGroup = envOr("KAFKA_GROUP", "index-orchestrator")
	c.KafkaTopic = envOr("KAFKA_TOPIC", "index-requests")
	c.WorkerConcurrency = intFromEnv("CONCURRENCY", 4)
	c.ReleaseTimeout = durationFromEnv("RELEASE_TIMEOUT", 45*time.Minute)
	return c
}

func envOr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}
func splitComma(s string) []string {
	var r []string
	for _, p := range strings.Split(s, ",") {
		p = strings.TrimSpace(p)
		if p != "" {
			r = append(r, p)
		}
	}
	return r
}
func intFromEnv(k string, def int) int {
	if v := os.Getenv(k); v != "" {
		if i, err := strconv.Atoi(v); err == nil {
			return i
		}
	}
	return def
}
func durationFromEnv(k string, def time.Duration) time.Duration {
	if v := os.Getenv(k); v != "" {
		if d, err := time.ParseDuration(v); err == nil {
			return d
		}
	}
	return def
}
