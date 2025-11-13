// helmrunner/lock_noop.go
package helmrunner

import (
	"context"
	"sync"
)

type MutexLock struct {
	capMu sync.Mutex
}

func (m *MutexLock) Acquire(ctx context.Context) error {
	return m.Acquire(ctx)
}
func (m *MutexLock) Release(ctx context.Context) error {
	return m.Release(ctx)
}
