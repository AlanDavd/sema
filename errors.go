package sema

import "errors"

var (
	// ErrTimeout is returned by AcquireTimeout when the wait exceeds its
	// deadline. It is distinct from context.DeadlineExceeded so callers can
	// tell a semaphore timeout apart from their own context's deadline.
	ErrTimeout = errors.New("sema: acquire timed out")

	// ErrQueueFull is returned when WithMaxWaiters is set and the wait
	// queue is already at capacity.
	ErrQueueFull = errors.New("sema: wait queue full")

	// ErrWeightExceedsCapacity is returned immediately, instead of
	// blocking forever, when a request asks for more than total capacity.
	ErrWeightExceedsCapacity = errors.New("sema: weight exceeds capacity")

	// errBusy is an internal reject reason for TryAcquire: the request
	// fits within capacity but the units aren't free right now.
	errBusy = errors.New("sema: not available")
)
