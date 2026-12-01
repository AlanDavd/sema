// Package httpsema is a net/http admission-control adapter: it acquires a
// weight from a sema.Semaphore before the handler runs and rejects with a
// retryable status when the service is saturated. As a driving adapter in
// the hexagonal sense, it depends only on the sema.Semaphore port, never on
// the concrete *sema.Weighted, so it can be tested against a fake.
package httpsema

import (
	"context"
	"errors"
	"net/http"
	"time"

	"sema"
)

type options struct {
	maxWait time.Duration
	weight  func(*http.Request) int64
	skip    func(*http.Request) bool
	reject  func(w http.ResponseWriter, r *http.Request, err error)
}

// Option configures Middleware.
type Option func(*options)

// WithMaxWait bounds how long a request waits for capacity before being
// rejected. 0 (the default) means wait indefinitely (bounded only by the
// request's own context).
func WithMaxWait(d time.Duration) Option {
	return func(o *options) { o.maxWait = d }
}

// WithWeight derives the weight to acquire from the request. The default
// is 1 per request.
func WithWeight(f func(*http.Request) int64) Option {
	return func(o *options) { o.weight = f }
}

// WithSkip exempts matching requests (e.g. health checks) from admission
// control entirely.
func WithSkip(f func(*http.Request) bool) Option {
	return func(o *options) { o.skip = f }
}

// WithRejectHandler overrides the response written when a request is
// rejected. The default maps the error to a status code per the outcome
// table in ARCHITECTURE.md.
func WithRejectHandler(f func(w http.ResponseWriter, r *http.Request, err error)) Option {
	return func(o *options) { o.reject = f }
}

// Middleware wraps next with admission control backed by sem: it acquires
// before next runs and releases when next returns.
func Middleware(sem sema.Semaphore, opts ...Option) func(http.Handler) http.Handler {
	o := options{
		weight: func(*http.Request) int64 { return 1 },
		reject: defaultReject,
	}
	for _, opt := range opts {
		opt(&o)
	}

	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if o.skip != nil && o.skip(r) {
				next.ServeHTTP(w, r)
				return
			}

			n := o.weight(r)
			var err error
			if o.maxWait > 0 {
				err = sem.AcquireTimeout(r.Context(), n, o.maxWait)
			} else {
				err = sem.Acquire(r.Context(), n)
			}
			if err != nil {
				o.reject(w, r, err)
				return
			}
			defer sem.Release(n)
			next.ServeHTTP(w, r)
		})
	}
}

func defaultReject(w http.ResponseWriter, r *http.Request, err error) {
	switch {
	case errors.Is(err, sema.ErrWeightExceedsCapacity):
		w.WriteHeader(http.StatusRequestEntityTooLarge)
	case errors.Is(err, context.Canceled):
		// Client already gone; nothing to write.
	default:
		// ErrTimeout, ErrQueueFull, or the caller's own deadline: all
		// retryable server-busy conditions.
		w.Header().Set("Retry-After", "1")
		w.WriteHeader(http.StatusServiceUnavailable)
	}
}
