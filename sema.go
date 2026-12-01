// Package sema provides a weighted, context-aware semaphore for bounding
// concurrent work. It is the domain core of the module: stdlib only, with
// no knowledge of HTTP, gRPC or any other transport. Transport adapters
// (sema/httpsema, sema/grpcsema) depend on the Semaphore port defined here,
// not the other way around.
package sema

import (
	"container/list"
	"context"
	"errors"
	"sync"
	"time"
)

// Weighted is a weighted semaphore that bounds concurrent work by a total
// capacity. It implements Semaphore.
type Weighted struct {
	mu         sync.Mutex
	size       int64
	cur        int64
	waiters    list.List // of *waiter
	name       string
	maxWaiters int
	hooks      Hooks
}

type waiter struct {
	n     int64
	ready chan struct{}
}

// New creates a weighted semaphore with the given total capacity. It
// panics if capacity is not positive.
func New(capacity int64, opts ...Option) *Weighted {
	if capacity <= 0 {
		panic("sema: capacity must be positive")
	}
	var o options
	for _, opt := range opts {
		opt(&o)
	}
	return &Weighted{
		size:       capacity,
		name:       o.name,
		maxWaiters: o.maxWaiters,
		hooks:      o.hooks,
	}
}

// Acquire blocks until n units are free or ctx is done. On cancellation it
// returns ctx.Err() and holds nothing. A request for more than the total
// capacity fails immediately with ErrWeightExceedsCapacity rather than
// blocking forever.
func (s *Weighted) Acquire(ctx context.Context, n int64) error {
	if n > s.size {
		s.hooks.reject(s.name, n, ErrWeightExceedsCapacity)
		return ErrWeightExceedsCapacity
	}

	start := time.Now()

	s.mu.Lock()
	if s.cur+n <= s.size && s.waiters.Len() == 0 {
		s.cur += n
		s.mu.Unlock()
		s.hooks.acquire(s.name, n, 0)
		return nil
	}

	if s.maxWaiters > 0 && s.waiters.Len() >= s.maxWaiters {
		s.mu.Unlock()
		s.hooks.reject(s.name, n, ErrQueueFull)
		return ErrQueueFull
	}

	ready := make(chan struct{})
	elem := s.waiters.PushBack(&waiter{n: n, ready: ready})
	s.mu.Unlock()

	select {
	case <-ready:
		s.hooks.acquire(s.name, n, time.Since(start))
		return nil
	case <-ctx.Done():
		err := ctx.Err()
		s.mu.Lock()
		select {
		case <-ready:
			// Granted concurrently with the cancellation; keep the units
			// rather than try to unwind the grant.
			err = nil
		default:
			isFront := s.waiters.Front() == elem
			s.waiters.Remove(elem)
			if isFront {
				s.notifyWaiters()
			}
		}
		s.mu.Unlock()
		if err != nil {
			s.hooks.reject(s.name, n, err)
		} else {
			s.hooks.acquire(s.name, n, time.Since(start))
		}
		return err
	}
}

// AcquireTimeout waits at most d for n units, returning ErrTimeout
// (distinct from the caller's own context error) if the wait exceeds it.
func (s *Weighted) AcquireTimeout(ctx context.Context, n int64, d time.Duration) error {
	timeoutCtx, cancel := context.WithTimeout(ctx, d)
	defer cancel()

	err := s.Acquire(timeoutCtx, n)
	if errors.Is(err, context.DeadlineExceeded) && ctx.Err() == nil {
		// Our derived timeout fired, not the caller's own context.
		return ErrTimeout
	}
	return err
}

// TryAcquire reports whether n units were free and, if so, holds them. It
// never blocks.
func (s *Weighted) TryAcquire(n int64) bool {
	if n > s.size {
		s.hooks.reject(s.name, n, ErrWeightExceedsCapacity)
		return false
	}
	s.mu.Lock()
	if s.cur+n <= s.size && s.waiters.Len() == 0 {
		s.cur += n
		s.mu.Unlock()
		s.hooks.acquire(s.name, n, 0)
		return true
	}
	s.mu.Unlock()
	s.hooks.reject(s.name, n, errBusy)
	return false
}

// Release returns n units. Releasing more than is held is a programmer
// error and panics.
func (s *Weighted) Release(n int64) {
	s.mu.Lock()
	s.cur -= n
	if s.cur < 0 {
		s.mu.Unlock()
		panic("sema: released more than held")
	}
	s.notifyWaiters()
	s.mu.Unlock()
	s.hooks.release(s.name, n)
}

// notifyWaiters wakes waiters from the front of the queue while they fit
// in the now-available capacity. Must be called with mu held.
func (s *Weighted) notifyWaiters() {
	for {
		front := s.waiters.Front()
		if front == nil {
			return
		}
		w := front.Value.(*waiter)
		if s.cur+w.n > s.size {
			// FIFO: a large waiter at the head blocks smaller ones
			// behind it by design (FR-7); don't skip past it.
			return
		}
		s.cur += w.n
		s.waiters.Remove(front)
		close(w.ready)
	}
}

// Capacity returns the total capacity. The value is a snapshot, for
// metrics only.
func (s *Weighted) Capacity() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.size
}

// InUse returns the units currently held. The value is a snapshot, for
// metrics only.
func (s *Weighted) InUse() int64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cur
}

// Waiters returns the current wait queue depth. The value is a snapshot,
// for metrics only.
func (s *Weighted) Waiters() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.waiters.Len()
}

// AcquirePermit acquires n units and returns a Permit whose Release
// returns them. Release is idempotent.
func (s *Weighted) AcquirePermit(ctx context.Context, n int64) (*Permit, error) {
	if err := s.Acquire(ctx, n); err != nil {
		return nil, err
	}
	return &Permit{s: s, n: n}, nil
}

// Go acquires n units, runs fn in a new goroutine, and releases when fn
// returns, including on panic.
func (s *Weighted) Go(ctx context.Context, n int64, fn func(context.Context)) error {
	p, err := s.AcquirePermit(ctx, n)
	if err != nil {
		return err
	}
	go func() {
		defer p.Release()
		fn(ctx)
	}()
	return nil
}
