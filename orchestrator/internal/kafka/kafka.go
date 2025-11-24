package kafka

import (
	"context"
	"log"

	"github.com/haydenrear/orchestrator/internal/config"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/haydenrear/orchestrator/internal/events"
)

type Handler[T events.IndexEvent] func(context.Context, T) error

// ConsumerClient defines the interface for Kafka consumer operations
type ConsumerClient interface {
	Run(ctx context.Context) error
	Close()
}

// RealConsumer implements ConsumerClient with real Kafka operations
type RealConsumer struct {
	cl  *kgo.Client
	cfg *config.KafkaConfig
}

func NewConsumer(cfg *config.KafkaConfig) (*RealConsumer, error) {
	opts := []kgo.Opt{
		kgo.SeedBrokers(cfg.Brokers...),
		kgo.ConsumeTopics(cfg.Topic),
		kgo.ConsumerGroup(cfg.Group),
		kgo.BlockRebalanceOnPoll(),
		kgo.DisableAutoCommit(),
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, err
	}
	return &RealConsumer{cl: cl, cfg: cfg}, nil
}

func (c *RealConsumer) Run(ctx context.Context) error {

	for {
		fetches := c.cl.PollFetches(ctx)
		if errs := fetches.Errors(); len(errs) > 0 {
			for _, e := range errs {
				log.Printf("kafka fetch err: %v", e)
			}
			continue
		}
		iter := fetches.RecordIter()
		for !iter.Done() {
			rec := iter.Next()

			ev, err := events.DecodeIndexEvent(rec.Value, rec.Headers)
			if err != nil {
				log.Printf("bad message: %v (offset=%d)", err, rec.Offset)
				// Decide if you want to DLQ instead of committing
				err := c.cl.CommitRecords(ctx, rec)
				if err != nil {
					log.Printf("Found error when committing kafka records %v.", err)
				}
				continue
			}

			// process with at-least-once semantics
			if err := c.cfg.Handlers(ctx, ev); err != nil {
				log.Printf("job error (will not commit): %v kind=%s", err, ev.Kind())
				continue // rely on idempotency for redelivery
			}

			commitErr := c.cl.CommitRecords(ctx, rec)
			if commitErr != nil {
				log.Printf("Found error when committing kafka records %v.", err)
			}
		}
	}
}

func (c *RealConsumer) Close() { c.cl.Close() }
