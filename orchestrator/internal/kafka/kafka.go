package kafka

import (
	"context"
	"encoding/json"
	"github.com/twmb/franz-go/pkg/kgo"
	"log"
)

type Config struct {
	Brokers       []string
	Group         string
	Topic         string
	MaxInFlight   int
	CommitOnStart bool
	OnMessage     func(context.Context, Event) error
}

type Event struct {
	RunID      string `json:"run_id"`
	LibraryDir string `json:"library_dir"`
	// optional knobs you can pass through to Helm values
	ImageTag string `json:"image_tag,omitempty"`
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
			var ev Event
			if err := json.Unmarshal(rec.Value, &ev); err != nil {
				log.Printf("bad message: %v", err)
				c.cl.CommitRecords(ctx, rec)
				continue
			}

			// process with at-least-once semantics
			if err := c.cfg.OnMessage(ctx, ev); err != nil {
				log.Printf("job error (will not commit): %v runID=%s", err, ev.RunID)
				continue // message will be re-delivered, rely on idempotency
			}

			c.cl.CommitRecords(ctx, rec)
		}
	}
}

func (c *Consumer) Close() { c.cl.Close() }
