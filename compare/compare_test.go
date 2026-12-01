// Package compare is a throwaway module, outside the sema module's own
// go.mod, whose only job is to benchmark sema.Weighted side by side with
// golang.org/x/sync/semaphore.Weighted. It exists so the comparison
// dependency never touches the core module's go.mod (stdlib only, Go
// 1.22+); this module alone needs x/sync and a newer Go toolchain.
package compare

import (
	"context"
	"testing"

	xsemaphore "golang.org/x/sync/semaphore"
	"sema"
)

func BenchmarkSemaTryAcquireRelease(b *testing.B) {
	s := sema.New(1)
	for i := 0; i < b.N; i++ {
		s.TryAcquire(1)
		s.Release(1)
	}
}

func BenchmarkXSyncTryAcquireRelease(b *testing.B) {
	s := xsemaphore.NewWeighted(1)
	for i := 0; i < b.N; i++ {
		s.TryAcquire(1)
		s.Release(1)
	}
}

func benchmarkSemaContended(b *testing.B, goroutines int) {
	ctx := context.Background()
	cap := int64(goroutines/2 + 1)
	s := sema.New(cap)
	b.SetParallelism(goroutines)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = s.Acquire(ctx, 1)
			s.Release(1)
		}
	})
}

func benchmarkXSyncContended(b *testing.B, goroutines int) {
	ctx := context.Background()
	cap := int64(goroutines/2 + 1)
	s := xsemaphore.NewWeighted(cap)
	b.SetParallelism(goroutines)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = s.Acquire(ctx, 1)
			s.Release(1)
		}
	})
}

func BenchmarkSemaContended1(b *testing.B)   { benchmarkSemaContended(b, 1) }
func BenchmarkXSyncContended1(b *testing.B)  { benchmarkXSyncContended(b, 1) }
func BenchmarkSemaContended8(b *testing.B)   { benchmarkSemaContended(b, 8) }
func BenchmarkXSyncContended8(b *testing.B)  { benchmarkXSyncContended(b, 8) }
func BenchmarkSemaContended64(b *testing.B)  { benchmarkSemaContended(b, 64) }
func BenchmarkXSyncContended64(b *testing.B) { benchmarkXSyncContended(b, 64) }
