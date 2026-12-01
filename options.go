package sema

import "time"

// Hooks are observability callbacks. They always run outside the
// semaphore's internal lock, so a slow or panicking hook cannot stall or
// corrupt semaphore state.
type Hooks struct {
	OnAcquire func(name string, n int64, waited time.Duration)
	OnRelease func(name string, n int64)
	OnReject  func(name string, n int64, err error)
}

func (h Hooks) acquire(name string, n int64, waited time.Duration) {
	if h.OnAcquire != nil {
		h.OnAcquire(name, n, waited)
	}
}

func (h Hooks) release(name string, n int64) {
	if h.OnRelease != nil {
		h.OnRelease(name, n)
	}
}

func (h Hooks) reject(name string, n int64, err error) {
	if h.OnReject != nil {
		h.OnReject(name, n, err)
	}
}

type options struct {
	name       string
	maxWaiters int
	hooks      Hooks
}

// Option configures a Weighted semaphore at construction.
type Option func(*options)

// WithName labels the semaphore for metrics and logs.
func WithName(name string) Option {
	return func(o *options) { o.name = name }
}

// WithMaxWaiters caps the wait queue; callers beyond the cap get
// ErrQueueFull immediately instead of queueing. 0 (the default) is
// unbounded.
func WithMaxWaiters(k int) Option {
	return func(o *options) { o.maxWaiters = k }
}

// WithHooks installs observability callbacks.
func WithHooks(h Hooks) Option {
	return func(o *options) { o.hooks = h }
}
