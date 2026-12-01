# Performance

Measured results for `sema`, and how to reproduce them. For the targets
these are measured against, see the Performance row in
[ARCHITECTURE.md](./ARCHITECTURE.md#non-functional-requirements).

## Environment

| | |
| --- | --- |
| Date | 2026-11-30 |
| CPU | Apple M1, 8 cores |
| OS | macOS 26.6.2 (Darwin 25.6.0, arm64) |
| Go | go1.26.0 darwin/arm64 |
| Command | `go test -run ^$ -bench . -benchmem -benchtime 1s -count 5` |

Single laptop run, not an isolated benchmarking rig — treat absolute
numbers as indicative, not a guarantee, and expect ±10-15% run-to-run
noise at the contended benchmarks. Medians across the 5 runs are reported
below; raw output is in `/tmp/sema_bench_core.txt` and
`/tmp/sema_bench_compare.txt` from this session.

## Reproducing

```sh
# Core micro-benchmarks (sema.go, stdlib only)
go test -run ^$ -bench . -benchmem -benchtime 1s -count 5 .

# Head-to-head against golang.org/x/sync/semaphore. This lives in its own
# module (compare/go.mod) specifically so the comparison dependency never
# touches the core module's go.mod, which stays stdlib-only.
cd compare && go test -run ^$ -bench . -benchmem -benchtime 1s -count 5 .
```

## Uncontended fast path

Target (ARCHITECTURE.md): `TryAcquire` + `Release` under 50ns, 0 allocations.

| Benchmark | ns/op | B/op | allocs/op |
| --- | --- | --- | --- |
| `TryAcquire` + `Release` | 29.8 | 0 | 0 |
| `Acquire` + `Release` (no contention) | 74.3 | 0 | 0 |
| `AcquirePermit` + `Permit.Release` | 104.7 | 32 | 1 |

**Met**: `TryAcquire`/`Release` is well under the 50ns target with zero
allocations. `Acquire` is slower than `TryAcquire` even with no
contention — it additionally reads the clock (`time.Now()`/`time.Since`)
to report wait duration to `OnAcquire`, which `TryAcquire` only does with
`waited=0`. `AcquirePermit`'s one allocation is the `*Permit` wrapper
itself, not the semaphore state.

## Contended `Acquire`

Target: allocate at most one waiter object per blocked `Acquire` call;
within 10% of `x/sync/semaphore` on its own benchmarks.

Capacity is set to `goroutines/2 + 1` so every benchmark actually forces
waiters through the queue instead of only hitting the fast path.

| Goroutines | ns/op | B/op | allocs/op |
| --- | --- | --- | --- |
| 1 | 296.1 | 175 | 2 |
| 8 | 814.9 | 175 | 2 |
| 64 | 1038 | 175 | 2 |

**Partially met**: every blocked `Acquire` allocates 2 objects, not 1 —
the `*waiter` struct and its `ready` channel are separate heap
allocations. `x/sync/semaphore` has the same shape (see below), so this
looks like an inherent cost of the channel-per-waiter design the two
share, not a regression specific to `sema`.

## Head-to-head vs `golang.org/x/sync/semaphore`

Target: within 10% of `x/sync/semaphore`'s own benchmarks.

| Benchmark | sema (ns/op) | x/sync (ns/op) | delta |
| --- | --- | --- | --- |
| `TryAcquire` + `Release` (uncontended) | 30.4 | 29.0 | +5% |
| Contended Acquire, 1 goroutine | 296.1 | 248.1 | +19% |
| Contended Acquire, 8 goroutines | 814.9 | 798.2 | +2% |
| Contended Acquire, 64 goroutines | 1038 | 895.3 | +16% |

Allocation profile is identical in every row (0 B/0 allocs uncontended,
175 B/2 allocs contended) — the gap is pure CPU time, not GC pressure.

**Not fully met** at low and high goroutine counts. The consistent
overhead traces to work `x/sync/semaphore` doesn't do at all: `sema`
calls `time.Now()`/`time.Since` around every blocking `Acquire` to feed
`OnAcquire`'s wait-duration argument, and runs `Hooks` nil-checks on
every acquire/release/reject. That is the cost of FR-12 (observability
hooks), not slack in the FIFO/queue logic itself — removing it would
mean dropping the wait-duration metric, which is the one otherwise
unavailable from the outside. At 8 goroutines the gap nearly disappears,
suggesting the fixed per-call overhead matters less as queueing and
scheduler contention start to dominate.

## What's not covered yet

- No soak test (30-minute mixed-weight run) — PRODUCT.md schedules that
  before each v1.x minor release, not for the initial v0.1 cut implemented
  so far.
- No CI regression gate on these numbers (ARCHITECTURE.md calls for
  benchmarks to fail CI on a >10% regression) — these are one manual run,
  not wired into automation yet.
- `httpsema` middleware overhead (acquire + handler + release through
  `net/http`) isn't separately benchmarked; the numbers above are the
  core semaphore only.
