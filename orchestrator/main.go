package orchestrator

import (
	"context"
	"log"
	_ "log"

	"github.com/haydenrear/orchestrator/inject"
	_ "github.com/haydenrear/orchestrator/internal/kafka"
)

func main() {
	runner, _ := inject.InitializeApp()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	if runner == nil {
		log.Fatalf("failed to instantiate HelmRunner")
	}
	defer runner.Runner.Close()

	stopJanitor := runner.Janitor.Start(ctx)
	defer stopJanitor()

	//go-ioc will automatically call NewKafkaConfig() to create the config
	defer runner.Consumer.Close()

	if err := runner.Consumer.Run(ctx); err != nil {
		log.Printf("consumer stopped: %v", err)
	}

}
