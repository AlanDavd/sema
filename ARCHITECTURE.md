# Architecture: Go Weighted Semaphore Module

Technical design for `sema`. For problem statement, goals, use cases and
functional requirements, see [PRODUCT.md](./PRODUCT.md).

## Package layout

Core stays dependency-free; adapters are separate modules/packages so pulling
in gRPC or OpenTelemetry is opt-in.

```mermaid
graph LR
    core["sema (core)<br/>stdlib only"]
    http["sema/httpsema"]
    grpcp["sema/grpcsema"]
    otel["sema/otelsema (P1)"]

    http --> core
    grpcp --> core
    otel --> core
    grpcp -.depends on.-> grpcgo["google.golang.org/grpc"]
    otel -.depends on.-> otelgo["OpenTelemetry"]
```

## Core data structure

```go
type Weighted struct{ /* mutex, size, cur, waiters list.List, opts */ }
```

- `size` / `cur`: capacity and units currently held.
- `waiters`: a FIFO `list.List` of pending acquire requests, each with its
  requested weight and a notification channel.
- All state is mutated under one mutex; waiters are notified by closing/
  sending on their channel, never by broadcasting.

### Acquire / Release flow

```mermaid
sequenceDiagram
    participant Caller
    participant Weighted
    participant WaiterQueue

    Caller->>Weighted: Acquire(ctx, n)
    Weighted->>Weighted: lock, check free capacity and queue
    alt capacity free, no queue
        Weighted-->>Caller: grant immediately
    else must wait
        Weighted->>WaiterQueue: push waiter with weight n and ready channel
        Weighted->>Weighted: unlock
        Caller->>Caller: block on ready channel or ctx.Done
        Note over Weighted,WaiterQueue: on Release, head-of-queue waiters<br/>that now fit are popped and signaled, in order
        WaiterQueue-->>Caller: ready channel closed, granted
    end
    Caller->>Weighted: Release(n)
    Weighted->>WaiterQueue: wake waiters from head while they fit
```

Fairness (FR-7) comes from only ever waking waiters starting at the head of
the queue: a large request at the head blocks everything behind it, by
design, rather than letting smaller requests jump ahead and starve it.

### Cancellation

On `ctx.Done()`, the caller removes its own waiter node from the queue under
the lock and returns `ctx.Err()`. Removing a head waiter re-evaluates the new
head against free capacity so waiters behind a cancelled one are woken if
they now fit — this is the one place a waiter other than the caller gets
signaled outside of `Release`.

### Permit, Go and hooks

- `Permit.Release()` uses `sync.Once` so a double release is a no-op instead
  of corrupting `cur`.
- `Go(ctx, n, fn)` wraps acquire, runs `fn` in a goroutine, and releases via
  `defer` so a panic in `fn` still returns the weight (then re-panics).
- Hook callbacks (`OnAcquire`/`OnRelease`/`OnReject`) fire after the mutex is
  released, never while it's held — a slow or panicking hook can't stall or
  corrupt the semaphore's internal state.

## Public API

```go
package sema

var (
    ErrTimeout               = errors.New("sema: acquire timed out")
    ErrQueueFull             = errors.New("sema: wait queue full")
    ErrWeightExceedsCapacity = errors.New("sema: weight exceeds capacity")
)

type Weighted struct{ /* mutex, size, cur, waiters list.List, opts */ }

func New(capacity int64, opts ...Option) *Weighted

// Core (x/sync compatible)
func (s *Weighted) Acquire(ctx context.Context, n int64) error
func (s *Weighted) TryAcquire(n int64) bool
func (s *Weighted) Release(n int64)

// Production extensions
func (s *Weighted) AcquireTimeout(ctx context.Context, n int64, d time.Duration) error
func (s *Weighted) AcquirePermit(ctx context.Context, n int64) (*Permit, error)
func (s *Weighted) Go(ctx context.Context, n int64, fn func(context.Context)) error
func (s *Weighted) Resize(capacity int64)            // P1
func (s *Weighted) Drain(ctx context.Context) error  // P1

// Introspection
func (s *Weighted) Capacity() int64
func (s *Weighted) InUse() int64
func (s *Weighted) Waiters() int

type Permit struct{ /* s *Weighted; n int64; once sync.Once */ }
func (p *Permit) Release()

// Options
type Option func(*options)
func WithName(name string) Option        // label for metrics and logs
func WithMaxWaiters(k int) Option        // 0 = unbounded (default)
func WithHooks(h Hooks) Option

type Hooks struct {
    OnAcquire func(name string, n int64, waited time.Duration)
    OnRelease func(name string, n int64)
    OnReject  func(name string, n int64, err error)
}
```

**Usage: worker-pool replacement in a batch job**

```go
sem := sema.New(int64(runtime.GOMAXPROCS(0)))
g, ctx := errgroup.WithContext(ctx)
for _, f := range files {
    p, err := sem.AcquirePermit(ctx, 1)
    if err != nil {
        break // ctx cancelled: stop spawning
    }
    g.Go(func() error {
        defer p.Release()
        return process(ctx, f)
    })
}
return g.Wait() // no workers to shut down
```

**Usage: memory-weighted handler**

```go
const unit = 64 << 20 // 64 MB per unit
mem := sema.New(32, sema.WithName("decode-mem")) // 2 GB budget

n := max(1, (r.ContentLength+unit-1)/unit)
if err := mem.AcquireTimeout(r.Context(), n, 2*time.Second); err != nil {
    http.Error(w, "server busy", http.StatusServiceUnavailable)
    return
}
defer mem.Release(n)
```

## HTTP and gRPC integration

Both adapters follow one rule: acquire before the handler runs, release when
it returns, and reject quickly with a retryable status when the service is
saturated.

```mermaid
sequenceDiagram
    participant Client
    participant Adapter as httpsema/grpcsema
    participant Sem as Weighted
    participant Handler

    Client->>Adapter: request / RPC
    Adapter->>Sem: AcquireTimeout(ctx, weight, MaxWait)
    alt acquired
        Sem-->>Adapter: ok
        Adapter->>Handler: run
        Handler-->>Adapter: response
        Adapter->>Sem: Release(weight)
        Adapter-->>Client: response
    else timed out / queue full / weight too large
        Sem-->>Adapter: ErrTimeout / ErrQueueFull / ErrWeightExceedsCapacity
        Adapter-->>Client: 503 Retry-After / RESOURCE_EXHAUSTED / 413 / INVALID_ARGUMENT
    end
```

**HTTP (`sema/httpsema`)**

```go
limiter := sema.New(200, sema.WithName("http"), sema.WithMaxWaiters(400))
mux.Handle("/api/", httpsema.Middleware(limiter,
    httpsema.WithMaxWait(500*time.Millisecond),
    httpsema.WithWeight(func(r *http.Request) int64 { return 1 }),
    httpsema.WithSkip(func(r *http.Request) bool { return r.URL.Path == "/healthz" }),
)(apiHandler))
```

**gRPC (`sema/grpcsema`)**

```go
srv := grpc.NewServer(
    grpc.ChainUnaryInterceptor(grpcsema.UnaryServerInterceptor(limiter,
        grpcsema.WithMethodWeights(map[string]int64{
            "/images.v1.Images/Resize": 8,
        }))),
    grpc.ChainStreamInterceptor(grpcsema.StreamServerInterceptor(limiter)),
)
```

Streams hold their weight for the life of the stream, so stream limits should
usually use a separate semaphore from unary calls.

**Outcome mapping**

| Outcome | HTTP response | gRPC status | Hook fired |
| --- | --- | --- | --- |
| Acquired (immediately or after waiting) | Handler runs | Handler runs | `OnAcquire` |
| Wait exceeded `MaxWait` (`ErrTimeout`) | 503 + `Retry-After: 1` | `RESOURCE_EXHAUSTED` | `OnReject` |
| Queue full (`ErrQueueFull`) | 503 + `Retry-After: 1` | `RESOURCE_EXHAUSTED` | `OnReject` |
| Weight > capacity | 413 Payload Too Large | `INVALID_ARGUMENT` | `OnReject` |
| Client went away (`context.Canceled`) | No write; connection is gone | `CANCELED` | `OnReject` |
| Caller deadline hit while waiting | 503 | `DEADLINE_EXCEEDED` | `OnReject` |

Rejection responses are customisable through `WithRejectHandler` (HTTP) and
`WithRejectStatus` (gRPC). Health, readiness and reflection endpoints are
skipped by default so a saturated server still reports healthy-but-busy
instead of being restarted.

## Non-functional requirements

| Area | Requirement |
| --- | --- |
| Performance | Uncontended `TryAcquire` + `Release` under 50 ns and 0 allocations. Contended `Acquire` allocates at most one waiter object. Within 10% of `x/sync/semaphore` on its own benchmarks. Measured results: [PERFORMANCE.md](./PERFORMANCE.md). |
| Correctness | No lost wake-ups, no leaked units on cancellation, no goroutine leaks. Passes `go test -race` and `goleak` in CI. |
| Fairness | Strict FIFO by default; a cancelled waiter at the head of the queue must wake those behind it if they now fit. |
| Safety | Over-release, negative weights and zero capacity panic with a clear message. Hooks run outside the lock and a panicking hook does not corrupt state. |
| Observability | Hooks are enough to build Prometheus or OpenTelemetry metrics: `sema_in_use`, `sema_capacity`, `sema_waiters`, `sema_wait_seconds` histogram, `sema_rejected_total{reason}`. A ready-made `sema/otelsema` adapter is P1. |
| Compatibility | Go 1.22 or later; CI tests the two most recent Go releases. Semantic versioning; no breaking changes after v1.0. |
| Dependencies | Core: stdlib only, under ~600 lines of non-test code. `grpcsema` depends on `google.golang.org/grpc`; `otelsema` on OpenTelemetry. |
| Documentation | GoDoc on every exported symbol, runnable `Example` tests, and a sizing guide explaining how to pick capacity and weights. |

## Testing and quality strategy

- **Unit tests** for every requirement in the FR table (see PRODUCT.md),
  including edge cases: `n = 0`, `n = capacity`, `n > capacity`, release of
  the exact held amount, and double `Permit.Release`.
- **Cancellation tests**: cancel a waiter at the head, middle and tail of the
  queue; verify units are never lost and that waiters behind a cancelled head
  are woken.
- **Race and leak checks**: `go test -race` on every CI run; `go.uber.org/goleak`
  in `TestMain` (test-only dependency).
- **Property and fuzz tests**: random sequences of acquire, cancel, release
  and resize checked against invariants (`0 ≤ InUse ≤ Capacity` after
  settling, FIFO order of grants).
- **Benchmarks** side by side with `x/sync/semaphore` at 1, 8 and 64
  goroutines; regressions over 10% fail CI.
- **Integration tests**: `httptest` server and `bufconn` gRPC server under
  synthetic overload, asserting status codes, `Retry-After`, and that health
  checks still pass.
- **Soak test**: 30-minute load run with mixed weights before each minor
  release, tracking heap, goroutine count and p99 wait time.

## Technical risks

| Risk | Mitigation |
| --- | --- |
| Strict FIFO lets one heavy request stall many light ones (head-of-line blocking) | Document it; recommend separate semaphores per cost class; consider P2 priority queueing |
| Streams hold weight for minutes and starve unary RPCs | Separate stream limiter recommended in docs and examples |
| Hooks that block (slow metrics exporters) add latency | Hooks run outside the lock; docs require them to be non-blocking |
