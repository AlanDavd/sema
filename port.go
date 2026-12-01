package sema

import (
	"context"
	"time"
)

// Semaphore is the port the core exposes to driving adapters (httpsema,
// grpcsema, ...). Adapters depend on this interface, not on *Weighted
// directly, so they stay decoupled from the domain implementation and are
// easy to test against a fake.
type Semaphore interface {
	Acquire(ctx context.Context, n int64) error
	TryAcquire(n int64) bool
	Release(n int64)
	AcquireTimeout(ctx context.Context, n int64, d time.Duration) error
}

var _ Semaphore = (*Weighted)(nil)
