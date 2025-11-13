package locker

import (
	"context"
	"sync"
)

type Locker interface {
	Acquire(ctx context.Context) error
	Release(ctx context.Context) error
}

type MutexLock struct {
	mu sync.Mutex
}

// NewMutexLock creates a new MutexLock with constructor injection
// This constructor is used by go-ioc for dependency injection with "mutex" qualifier
func NewMutexLock() *MutexLock {
	return &MutexLock{mu: sync.Mutex{}}
}

func (m *MutexLock) Acquire(ctx context.Context) error {
	// Check if context is already done before acquiring
	select {
	case <-ctx.Done():
		return ctx.Err()
	default:
	}

	// Lock (blocking call - respects context cancellation after lock)
	m.mu.Lock()
	return nil
}

func (m *MutexLock) Release(ctx context.Context) error {
	m.mu.Unlock()
	return nil
}
