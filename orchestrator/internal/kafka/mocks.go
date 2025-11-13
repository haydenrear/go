package kafka

import (
	"context"
	"log"

	"github.com/haydenrear/orchestrator/internal/config"
	"github.com/haydenrear/orchestrator/internal/events"
)

// MockConsumer is a mock implementation of ConsumerClient for testing
type MockConsumer struct {
	RunFunc        func(ctx context.Context) error
	CloseFunc      func()
	RunCallCount   int
	CloseCallCount int
	HandledEvents  []events.IndexEvent
	cfg            *config.KafkaConfig
}

// NewMockConsumer creates a new MockConsumer with the provided config
// This constructor is used by go-ioc for dependency injection with "mock" qualifier
func NewMockConsumer(cfg *config.KafkaConfig) *MockConsumer {
	return &MockConsumer{
		cfg:           cfg,
		HandledEvents: make([]events.IndexEvent, 0),
	}
}

func (m *MockConsumer) Run(ctx context.Context) error {
	m.RunCallCount++
	if m.RunFunc != nil {
		return m.RunFunc(ctx)
	}
	log.Printf("Mock: consumer run")
	return nil
}

func (m *MockConsumer) Close() {
	m.CloseCallCount++
	if m.CloseFunc != nil {
		m.CloseFunc()
	}
	log.Printf("Mock: consumer closed")
}
