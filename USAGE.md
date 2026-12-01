# Usage guide

Practical examples for `sema`. For *why* each piece exists, see
[PRODUCT.md](./PRODUCT.md); for *how* it's built, see
[ARCHITECTURE.md](./ARCHITECTURE.md).

## Install

```sh
go get github.com/AlanDavd/sema
```

```go
import "sema" // replace with your real import path once published
```

## Core concepts

- **Capacity** is the total number of units a `Weighted` semaphore has to
  hand out. Set it once at construction with `sema.New(capacity)`.
- **Weight** is how many units a given piece of work costs. Most callers
  use weight 1 per unit of work; a few scale it (e.g. by payload size) so
  one limiter can express different costs for different work.
- **FIFO queue.** If a request can't be satisfied immediately, it joins a
  queue and is granted in order. A large request at the head of the queue
  blocks smaller ones behind it on purpose — see
  [Pitfalls](#pitfalls) below.

## Quick start: blocking Acquire/Release

```go
sem := sema.New(10) // 10 units of capacity

if err := sem.Acquire(ctx, 1); err != nil {
    return err // ctx was cancelled or timed out while waiting
}
defer sem.Release(1)

// do the bounded work
```

`Acquire` blocks until the weight is free or `ctx` is done. This is a
one-line swap for `golang.org/x/sync/semaphore`'s `Acquire` — same
signature, same semantics, plus the rest of this guide.

## Non-blocking: TryAcquire

Use this when you'd rather skip the work than wait for it:

```go
if !sem.TryAcquire(1) {
    return errors.New("busy, try again later")
}
defer sem.Release(1)
```

`TryAcquire` never blocks and never queues; it either gets the weight
right now or it doesn't.

## Bounded wait: AcquireTimeout

Use this to cap *how long* you'll wait, independent of (and distinct
from) the caller's own context deadline:

```go
if err := sem.AcquireTimeout(ctx, 1, 500*time.Millisecond); err != nil {
    // err is sema.ErrTimeout if our own 500ms wait expired, or the
    // caller's ctx.Err() if ctx was cancelled/expired first — these are
    // never confused with each other.
    return err
}
defer sem.Release(1)
```

This matters for admission control: you want "server busy, retry" to
look different from "the request itself was cancelled."

## Permits: the recommended pattern

Bare `Acquire`/`Release` pairs are easy to get wrong when the weight
passed to `Release` has to match an `Acquire` call that happened several
functions away, or when a code path might release twice. `Permit` fixes
both:

```go
p, err := sem.AcquirePermit(ctx, 1)
if err != nil {
    return err
}
defer p.Release() // safe even if something else also calls p.Release()
```

`Permit.Release` is idempotent — calling it twice (e.g. once in a `defer`
and once explicitly on an early-success path) is a no-op the second
time, not a double-release panic.

## Fire-and-forget work: Go

For the common "acquire, spawn a goroutine, release when it's done"
shape:

```go
err := sem.Go(ctx, 1, func(ctx context.Context) {
    process(ctx, item)
})
if err != nil {
    // couldn't acquire; nothing was spawned
}
```

`Go` acquires synchronously (so `err != nil` means it never started a
goroutine at all), then runs `fn` in a new goroutine and releases when
`fn` returns — including if `fn` panics, since the release is `defer`red
around it. An unrecovered panic in `fn` still crashes the process, same
as any other goroutine; `sema` doesn't swallow it.

## Options

```go
sem := sema.New(200,
    sema.WithName("api"),          // label for metrics/logs
    sema.WithMaxWaiters(400),      // load-shed past this queue depth
    sema.WithHooks(sema.Hooks{
        OnAcquire: func(name string, n int64, waited time.Duration) {
            acquireDuration.WithLabelValues(name).Observe(waited.Seconds())
        },
        OnRelease: func(name string, n int64) {
            // e.g. decrement a gauge
        },
        OnReject: func(name string, n int64, err error) {
            rejectedTotal.WithLabelValues(name, reason(err)).Inc()
        },
    }),
)
```

Hooks always run *outside* the semaphore's internal lock, so a slow
metrics exporter adds latency to the hook call but can never deadlock or
stall other callers. They do run synchronously on the calling goroutine,
though — keep them fast (a counter increment, not a network call).

`WithMaxWaiters` caps the wait queue. Once it's full, further `Acquire`
calls fail immediately with `sema.ErrQueueFull` instead of growing the
queue without bound — this is the knob for shedding load instead of
piling up unbounded goroutines waiting on the semaphore itself.

## Introspection

```go
sem.Capacity() // total units
sem.InUse()    // units currently held
sem.Waiters()  // current queue depth
```

These are point-in-time snapshots, intended for metrics/health endpoints,
not for coordination logic (don't `if sem.InUse() < sem.Capacity()` then
`Acquire` — just call `Acquire` or `TryAcquire` and let it decide).

```go
http.HandleFunc("/debug/sema", func(w http.ResponseWriter, r *http.Request) {
    fmt.Fprintf(w, "in_use=%d/%d waiters=%d\n", sem.InUse(), sem.Capacity(), sem.Waiters())
})
```

## HTTP admission control (`sema/httpsema`)

Acquire before the handler runs, release when it returns, reject with a
retryable status when saturated:

```go
import "sema/httpsema"

limiter := sema.New(200, sema.WithName("http"), sema.WithMaxWaiters(400))

mux.Handle("/api/", httpsema.Middleware(limiter,
    httpsema.WithMaxWait(500*time.Millisecond),
    httpsema.WithWeight(func(r *http.Request) int64 { return 1 }),
    httpsema.WithSkip(func(r *http.Request) bool { return r.URL.Path == "/healthz" }),
)(apiHandler))
```

Default rejection behavior: 413 if the request's weight exceeds total
capacity, 503 with `Retry-After: 1` for a timed-out wait or a full queue,
and no response written if the client already disconnected. Override it
with `httpsema.WithRejectHandler` if you need a different body or status
mapping. `httpsema.Middleware` takes a `sema.Semaphore` (an interface),
not the concrete type, so you can test handlers against a fake limiter
without a real `*sema.Weighted` — see
[ARCHITECTURE.md's package layout](./ARCHITECTURE.md#package-layout) for
why that's the shape.

## Patterns

### Replace a worker pool in a batch job

No workers to start or shut down — concurrency just drops to zero when
the loop ends:

```go
sem := sema.New(int64(runtime.GOMAXPROCS(0)))
g, ctx := errgroup.WithContext(ctx)
for _, f := range files {
    p, err := sem.AcquirePermit(ctx, 1)
    if err != nil {
        break // ctx was cancelled: stop spawning more
    }
    g.Go(func() error {
        defer p.Release()
        return process(ctx, f)
    })
}
return g.Wait()
```

### Memory-bounded handler

Weight scales with the cost of the work, not a flat 1 per request:

```go
const unit = 64 << 20 // 64 MB per unit
mem := sema.New(32, sema.WithName("decode-mem")) // 2 GB budget total

n := max(1, (r.ContentLength+unit-1)/unit)
if err := mem.AcquireTimeout(r.Context(), n, 2*time.Second); err != nil {
    http.Error(w, "server busy", http.StatusServiceUnavailable)
    return
}
defer mem.Release(n)
```

### Database connection guard

Fail fast instead of letting callers pile up waiting on the pool itself:

```go
dbSem := sema.New(int64(pool.MaxOpenConns()))

p, err := dbSem.AcquirePermit(ctx, 1)
if err != nil {
    return err
}
defer p.Release()

conn, err := pool.Acquire(ctx)
```

### Downstream fan-out

Bound how many concurrent calls to a slow dependency the process makes,
regardless of how many requests are asking for it:

```go
downstream := sema.New(20, sema.WithName("downstream-x"))

func callDownstream(ctx context.Context, req Request) (Response, error) {
    if err := downstream.Acquire(ctx, 1); err != nil {
        return Response{}, err
    }
    defer downstream.Release(1)
    return client.Call(ctx, req)
}
```

## Pitfalls

- **Head-of-line blocking.** FIFO means a queued request for a large
  weight blocks smaller requests behind it, even if the smaller ones
  would otherwise fit in the free capacity. This is deliberate (it
  prevents a heavy request from starving indefinitely behind a stream of
  small ones) but it means mixing very different weight classes on one
  semaphore can add latency to the small ones. If that matters, use
  separate semaphores per cost class.
- **`n > capacity` always fails**, immediately, with
  `sema.ErrWeightExceedsCapacity` — it never blocks waiting for a
  capacity that can never be reached. Check this isn't a sizing bug
  before treating it as transient.
- **Over-release panics.** `Release(n)` where `n` exceeds what's
  currently held is a programming error, not a runtime condition to
  handle — it panics immediately, the same as `x/sync/semaphore`. Prefer
  `AcquirePermit`/`Permit.Release()` over bare `Acquire`/`Release()` pairs
  so the right `n` is never separated from its `Release` call.
- **Streams hold weight for a long time.** If you're using
  `sema/httpsema` or an equivalent pattern for gRPC streams (once that
  adapter exists), remember a stream can hold its weight for minutes —
  use a separate semaphore from your unary/request-scoped limiter so
  long streams don't starve short requests.
- **Hooks must stay fast.** They run synchronously, outside the lock, on
  the calling goroutine — a hook that blocks (e.g. a slow network call to
  a metrics backend) adds that latency directly to every `Acquire`,
  `Release`, or rejection.
