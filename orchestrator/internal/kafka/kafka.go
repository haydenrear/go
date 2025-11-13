package kafka

import (
	"context"
	"log"

	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/haydenrear/orchestrator/internal/events"
)

type Handler[T events.IndexEvent] func(context.Context, T) error

type Config struct {
	Brokers       []string
	Group         string
	Topic         string
	MaxInFlight   int
	CommitOnStart bool
	Handlers      func(ctx context.Context, ev events.IndexEvent) error
}

type Consumer struct {
	cl  *kgo.Client
	cfg Config
}

func NewConsumer(cfg Config) (*Consumer, error) {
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
	return &Consumer{cl: cl, cfg: cfg}, nil
}

func (c *Consumer) Run(ctx context.Context) error {

	// Start janitor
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
				c.cl.CommitRecords(ctx, rec)
				continue
			}

			// process with at-least-once semantics
			if err := c.cfg.Handlers(ctx, ev); err != nil {
				log.Printf("job error (will not commit): %v kind=%s", err, ev.Kind())
				continue // rely on idempotency for redelivery
			}

			c.cl.CommitRecords(ctx, rec)
		}
	}
}

func (c *Consumer) Close() { c.cl.Close() }
