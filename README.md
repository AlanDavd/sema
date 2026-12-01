<!--
  Badges below point at github.com/AlanDavd/sema — a placeholder. Before
  publishing: find-and-replace AlanDavd/sema with the real GitHub path in
  this file, and rename the module in go.mod (and the "sema" import in
  httpsema/ and compare/) to match.
-->
# sema

[![CI](https://github.com/AlanDavd/sema/actions/workflows/ci.yml/badge.svg)](https://github.com/AlanDavd/sema/actions/workflows/ci.yml)
[![Go Reference](https://pkg.go.dev/badge/github.com/AlanDavd/sema.svg)](https://pkg.go.dev/github.com/AlanDavd/sema)
[![Go Report Card](https://goreportcard.com/badge/github.com/AlanDavd/sema)](https://goreportcard.com/report/github.com/AlanDavd/sema)
[![Go Version](https://img.shields.io/github/go-mod/go-version/AlanDavd/sema)](./go.mod)
[![License: BSD-3-Clause](https://img.shields.io/badge/License-BSD--3--Clause-blue.svg)](./LICENSE)

A small, dependency-free Go module providing a **weighted, context-aware
semaphore** for bounding concurrent work in production HTTP and gRPC
services. It keeps the proven core of
[`golang.org/x/sync/semaphore`](https://pkg.go.dev/golang.org/x/sync/semaphore)
and adds what teams otherwise rebuild by hand: timeouts, safe release
helpers, observability hooks, and drop-in server middleware.

```go
limiter := sema.New(200, sema.WithMaxWaiters(400))

p, err := limiter.AcquirePermit(ctx, 1)
if err != nil {
    return err // caller's context was done, or the queue was full
}
defer p.Release()

// ... do bounded work ...
```

## Why

Services fail under load when unbounded goroutines compete for finite
resources: memory, database connections, file descriptors, downstream API
quota. The usual fixes both have a cost:

- **Fixed worker pools** bound concurrency but need explicit start-up,
  channel plumbing and shutdown, and can leak goroutines if shutdown is
  missed.
- **`x/sync/semaphore`** bounds concurrency without workers, but only
  offers `Acquire`, `TryAcquire` and `Release` — timeouts, metrics, load
  shedding and request middleware are left to every team to build, each
  slightly differently.

`sema` starts from `x/sync/semaphore`'s proven core and ships the rest.
See [PRODUCT.md](./PRODUCT.md) for the full problem statement, goals and
use cases.

## Status

**Pre-v1.0.** The core semaphore (capacity, weights, timeouts, FIFO
fairness, permits, hooks, queue caps) and the `net/http` admission-control
middleware are implemented and tested. Not yet built: gRPC interceptors,
an OpenTelemetry adapter, runtime `Resize`/`Drain`, and priority queueing
— see the milestones in [PRODUCT.md](./PRODUCT.md#success-metrics-milestones-and-risks)
for what ships when. The public API may still change before v1.0; after
that, semantic versioning applies and it won't.

## Install

```sh
go get github.com/AlanDavd/sema
```

Requires Go 1.22 or later. The core package has zero non-stdlib
dependencies; `sema/httpsema` only adds `net/http` from the standard
library.

## Documentation

| Doc | What's in it |
| --- | --- |
| [USAGE.md](./USAGE.md) | Worked examples: basic acquire/release, timeouts, permits, hooks, the `net/http` middleware, and common patterns (worker-pool replacement, memory-bounded handlers, DB connection guards). |
| [PRODUCT.md](./PRODUCT.md) | Problem statement, goals/non-goals, target users and use cases, functional requirements, milestones. |
| [ARCHITECTURE.md](./ARCHITECTURE.md) | Technical design: package layout, the acquire/release algorithm, the hexagonal port/adapter split, the public API, non-functional requirements. |
| [PERFORMANCE.md](./PERFORMANCE.md) | Measured benchmark results, including head-to-head numbers against `x/sync/semaphore`, and how to reproduce them. |
| [pkg.go.dev](https://pkg.go.dev/github.com/AlanDavd/sema) | GoDoc reference for every exported symbol. |

## Design in one paragraph

Each unit of work runs in its own goroutine (or the request goroutine the
server already created) and must acquire a weight before starting; it
releases the weight when done. There are no long-lived workers, so
nothing needs shutting down. Weights let one limiter express different
costs — a 512 MB image resize can take 8 units while a 64 MB thumbnail
takes 1. The core package (`sema`) never imports HTTP or gRPC; adapters
like `sema/httpsema` depend on a small `Semaphore` port interface instead
of the concrete type, so they stay swappable and unit-testable against a
fake. Full detail in [ARCHITECTURE.md](./ARCHITECTURE.md).

## Correctness and performance

- `go test -race` and table-driven tests cover every functional
  requirement, including FIFO ordering, cancellation at the head/middle/tail
  of the wait queue, double-release safety, and panic safety — see
  [ARCHITECTURE.md's testing strategy](./ARCHITECTURE.md#testing-and-quality-strategy).
- Uncontended `TryAcquire`+`Release` runs in ~30ns with zero allocations;
  contended `Acquire` is within single-digit to ~20% of `x/sync/semaphore`
  depending on contention, with the gap attributable to the wait-duration
  metric `x/sync/semaphore` doesn't have. Full numbers and methodology in
  [PERFORMANCE.md](./PERFORMANCE.md).

## Contributing

```sh
go build ./...
go vet ./...
go test -race -cover ./...
```

Keep the core package (`sema`) stdlib-only — adapters that need an
external dependency (gRPC, OpenTelemetry) belong in their own
sub-package, per [ARCHITECTURE.md](./ARCHITECTURE.md#package-layout).

## License

[BSD-3-Clause](./LICENSE)
