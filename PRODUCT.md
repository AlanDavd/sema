# Go Weighted Semaphore Module

> Technical design, public API and diagrams live in [ARCHITECTURE.md](./ARCHITECTURE.md).

## Overview

`sema` (working name) is a small, dependency-free Go module that provides a weighted, context-aware semaphore for bounding concurrent work in production HTTP and gRPC services. It keeps the proven core of `golang.org/x/sync/semaphore` and adds what teams otherwise rebuild by hand: timeouts, non-blocking and bounded-wait acquisition, safe release helpers, runtime resizing, observability hooks, and drop-in server middleware.

**Problem.** Services fail under load when unbounded goroutines compete for finite resources: memory, database connections, file descriptors, downstream API quota. Teams usually reach for one of two patterns, each with a cost:

- **Fixed worker pools** bound concurrency, but need explicit start-up, channel plumbing and shutdown. Idle workers sit in memory, and a pool can leak goroutines if shutdown is missed.
- **`x/sync/semaphore`** bounds concurrency without workers, but offers only `Acquire`, `TryAcquire` and `Release`. Timeouts, metrics, load shedding and request middleware are left to every team, and implemented differently each time.

**Approach.** Each unit of work runs in its own goroutine (or in the request goroutine the server already created) and must acquire a weight before starting. When the work ends, it releases the weight. There are no long-lived workers, so nothing needs shutting down when the work is done: concurrency simply drops to zero. Weights let one limiter express different costs, so a 512 MB image resize can take 8 units while a 64 MB thumbnail takes 1.

## Goals and non-goals

**Goals**

1. Bound concurrent work by weight, with correct behaviour under context cancellation and deadlines.
2. Match the `x/sync/semaphore` semantics closely enough that migration is a one-line import change for the core API.
3. Ship first-class `net/http` middleware and gRPC unary and stream interceptors that shed load with the right status codes.
4. Expose metrics and tracing hooks without importing any metrics library.
5. Stay small and dependency-free in the core package.

**Non-goals**

- A distributed or cross-process rate limiter. This is an in-process limiter only.
- Token-bucket or requests-per-second rate limiting. `golang.org/x/time/rate` already covers that.
- A job queue, retry engine or scheduler. Work that cannot acquire is rejected or waits; it is never persisted.
- Adaptive concurrency (AIMD, Vegas, gradient). Possible follow-up; out of scope for v1.

## Target users and use cases

The primary user is a Go backend engineer who owns a service that must stay up when traffic or payload size spikes. The module serves both servers that handle many requests at once and programs that run one job at a time but fan out internally.

| Use case | Context | How the semaphore is used | Example weight |
| --- | --- | --- | --- |
| HTTP admission control | Concurrent server | Middleware acquires before the handler runs; rejects with 503 when full | 1 per request |
| gRPC admission control | Concurrent server | Unary and stream interceptors; rejects with `RESOURCE_EXHAUSTED` | 1 per RPC, or per method |
| Memory-bounded processing | HTTP or gRPC | Handler acquires weight proportional to payload size before decoding | 1 unit per 64 MB |
| Database connection guard | Any service | Acquire before borrowing from the pool so callers fail fast instead of piling up | 1 per connection, 2 per transaction |
| Downstream fan-out | Concurrent server | Bound parallel calls to a slow dependency per process | 1 per outbound call |
| Batch and CLI fan-out | Non-concurrent app (single main goroutine) | `errgroup` + semaphore to process N files in parallel without a worker pool | 1 per file, or by file size |
| Background jobs | Worker or cron process | Bound concurrent jobs; graceful drain on shutdown via `AcquireAll` | By job class |

**Non-concurrent servers** here means programs whose top-level flow is sequential (a CLI, a migration, a single-threaded job runner) but that spawn goroutines for sub-tasks. For them, the semaphore replaces a worker pool with a loop that acquires, spawns and moves on.

## Functional requirements

P0 ships in v1.0; P1 ships in v1.x; P2 is considered later.

| ID | Requirement | Priority |
| --- | --- | --- |
| FR-1 | Creating a semaphore requires a positive capacity; zero or negative capacity is rejected at construction. | P0 |
| FR-2 | Acquiring blocks until the requested weight is free or the caller's context is done. On cancellation it returns the context's error and holds nothing. | P0 |
| FR-3 | A non-blocking acquire attempt succeeds and holds the weight only if it is free right now; it never blocks. | P0 |
| FR-4 | Releasing returns units. Releasing more than is held is a programmer error and panics, matching `x/sync`. | P0 |
| FR-5 | A bounded-wait acquire waits at most a given duration, returning a distinct timeout error (not the caller's own deadline error). | P0 |
| FR-6 | Requests for more weight than total capacity fail immediately instead of blocking forever (an `x/sync` foot-gun). | P0 |
| FR-7 | Waiters are served FIFO. A large waiter at the head blocks smaller ones behind it, preventing starvation of heavy requests. | P0 |
| FR-8 | A "run in goroutine" helper acquires, runs the work, and releases when it returns, including on panic. | P0 |
| FR-9 | A permit/handle abstraction lets callers `defer` a single release call; releasing twice is safe and cannot corrupt counts. | P0 |
| FR-10 | A queue-depth cap option rejects extra waiters immediately once the queue is full (load shedding). | P0 |
| FR-11 | Introspection into current capacity, in-use units and waiter count, for metrics. | P0 |
| FR-12 | Callback hooks for acquired, released and rejected events, and wait duration, that never run while internal state is locked. | P0 |
| FR-13 | Capacity can be changed at runtime. Shrinking never revokes held units; new acquisitions wait until usage falls below the new limit. | P1 |
| FR-14 | A "wait for everything to drain" call, for graceful shutdown. | P1 |
| FR-15 | Optional LIFO or priority queueing for latency-sensitive load shedding. | P2 |
| FR-16 | Weight-function helpers, e.g. deriving weight from payload size, for memory-proportional admission. | P1 |

## Success metrics, milestones and risks

**Success metrics**

- Adopted by at least 3 internal services within one quarter of v1.0.
- Services using the middleware keep p99 latency of accepted requests within 2x of baseline at 3x normal load, and shed the excess with 503 / `RESOURCE_EXHAUSTED` instead of timing out or running out of memory.
- Zero correctness bugs (lost units, deadlocks, leaks) reported after v1.0.
- Test coverage of the core package at or above 95%.

**Milestones**

1. **v0.1 Core**: FR-1 to FR-9, unit, race and fuzz tests, benchmarks against `x/sync`.
2. **v0.2 Production controls**: FR-10 to FR-12 (queue cap, introspection, hooks).
3. **v0.3 Adapters**: `httpsema` and `grpcsema` with integration tests and examples.
4. **v1.0 Stable**: API freeze, docs and sizing guide, soak test, first internal adopters.
5. **v1.1**: Resize, drain, weight helpers, OpenTelemetry adapter.

**Risks and mitigations**

| Risk | Mitigation |
| --- | --- |
| Mis-sized capacity either wastes resources or rejects healthy traffic | Sizing guide; metrics hooks; runtime resize for tuning without redeploy |
| Scope creep toward a full rate-limiting framework | Non-goals above are enforced in review |
