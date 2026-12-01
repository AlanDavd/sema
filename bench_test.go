package sema

import (
	"context"
	"testing"
)

// Uncontended fast path: FR target is <50ns and 0 allocations.
func BenchmarkTryAcquireRelease(b *testing.B) {
	s := New(1)
	for i := 0; i < b.N; i++ {
		s.TryAcquire(1)
		s.Release(1)
	}
}

func BenchmarkAcquireReleaseUncontended(b *testing.B) {
	ctx := context.Background()
	s := New(1)
	for i := 0; i < b.N; i++ {
		_ = s.Acquire(ctx, 1)
		s.Release(1)
	}
}

// Contended Acquire at increasing goroutine counts, weight 1 against a
// capacity that forces waiting (capacity = concurrency/2) so every
// benchmark actually exercises the wait queue.
func benchmarkAcquireContended(b *testing.B, goroutines int) {
	ctx := context.Background()
	cap := int64(goroutines/2 + 1)
	s := New(cap)

	b.SetParallelism(goroutines)
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			_ = s.Acquire(ctx, 1)
			s.Release(1)
		}
	})
}

func BenchmarkAcquireContended1(b *testing.B)  { benchmarkAcquireContended(b, 1) }
func BenchmarkAcquireContended8(b *testing.B)  { benchmarkAcquireContended(b, 8) }
func BenchmarkAcquireContended64(b *testing.B) { benchmarkAcquireContended(b, 64) }

func BenchmarkAcquirePermit(b *testing.B) {
	ctx := context.Background()
	s := New(1)
	for i := 0; i < b.N; i++ {
		p, _ := s.AcquirePermit(ctx, 1)
		p.Release()
	}
}
