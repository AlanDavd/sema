package sema

import (
	"context"
	"errors"
	"runtime"
	"sync"
	"testing"
	"time"
)

func TestNewPanicsOnNonPositiveCapacity(t *testing.T) {
	for _, c := range []int64{0, -1} {
		func() {
			defer func() {
				if recover() == nil {
					t.Errorf("New(%d) did not panic", c)
				}
			}()
			New(c)
		}()
	}
}

func TestTryAcquireBoundaries(t *testing.T) {
	s := New(4)

	if !s.TryAcquire(0) {
		t.Error("TryAcquire(0) should always succeed")
	}
	if !s.TryAcquire(4) {
		t.Error("TryAcquire(capacity) should succeed when nothing else is held")
	}
	s.Release(4)

	if s.TryAcquire(5) {
		t.Error("TryAcquire(n > capacity) must never succeed")
	}

	if !s.TryAcquire(4) {
		t.Fatal("TryAcquire(capacity) should succeed")
	}
	if s.TryAcquire(1) {
		t.Error("TryAcquire should fail when no units are free")
	}
	s.Release(4)
}

func TestReleaseExactHeldAmount(t *testing.T) {
	s := New(2)
	if !s.TryAcquire(2) {
		t.Fatal("expected TryAcquire to succeed")
	}
	s.Release(2)
	if s.InUse() != 0 {
		t.Errorf("InUse() = %d, want 0", s.InUse())
	}
}

func TestReleaseMoreThanHeldPanics(t *testing.T) {
	s := New(2)
	s.TryAcquire(1)
	defer func() {
		if recover() == nil {
			t.Error("Release beyond held amount did not panic")
		}
	}()
	s.Release(2)
}

func TestAcquireWeightExceedsCapacity(t *testing.T) {
	s := New(2)
	err := s.Acquire(context.Background(), 3)
	if !errors.Is(err, ErrWeightExceedsCapacity) {
		t.Errorf("Acquire(n > capacity) = %v, want ErrWeightExceedsCapacity", err)
	}
}

func TestAcquireBlocksUntilRelease(t *testing.T) {
	s := New(1)
	if !s.TryAcquire(1) {
		t.Fatal("expected TryAcquire to succeed")
	}

	acquired := make(chan struct{})
	go func() {
		if err := s.Acquire(context.Background(), 1); err != nil {
			t.Errorf("Acquire failed: %v", err)
		}
		close(acquired)
	}()

	select {
	case <-acquired:
		t.Fatal("Acquire returned before Release")
	case <-time.After(50 * time.Millisecond):
	}

	s.Release(1)

	select {
	case <-acquired:
	case <-time.After(time.Second):
		t.Fatal("Acquire did not unblock after Release")
	}
}

func TestAcquireTimeoutDistinctFromCallerDeadline(t *testing.T) {
	s := New(1)
	s.TryAcquire(1)
	defer s.Release(1)

	t.Run("semaphore timeout", func(t *testing.T) {
		err := s.AcquireTimeout(context.Background(), 1, 20*time.Millisecond)
		if !errors.Is(err, ErrTimeout) {
			t.Errorf("AcquireTimeout = %v, want ErrTimeout", err)
		}
	})

	t.Run("caller deadline wins", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		defer cancel()
		err := s.AcquireTimeout(ctx, 1, time.Hour)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("AcquireTimeout = %v, want context.DeadlineExceeded", err)
		}
		if errors.Is(err, ErrTimeout) {
			t.Error("caller's own deadline must not be reported as ErrTimeout")
		}
	})
}

func TestFIFOFairness(t *testing.T) {
	s := New(1)
	s.TryAcquire(1)

	var order []int
	var mu sync.Mutex
	var wg sync.WaitGroup

	// Queue up 3 waiters for 1 unit each, in order.
	starts := make([]chan struct{}, 3)
	for i := 0; i < 3; i++ {
		starts[i] = make(chan struct{})
	}
	for i := 0; i < 3; i++ {
		i := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			close(starts[i])
			if err := s.Acquire(context.Background(), 1); err != nil {
				t.Errorf("Acquire failed: %v", err)
				return
			}
			mu.Lock()
			order = append(order, i)
			mu.Unlock()
			s.Release(1)
		}()
		<-starts[i]
		// Give the goroutine time to actually land in the wait queue
		// before queueing the next one.
		for j := 0; j < 100 && s.Waiters() <= i; j++ {
			time.Sleep(time.Millisecond)
		}
	}

	s.Release(1) // release the initial hold, letting waiter 0 go first
	wg.Wait()

	mu.Lock()
	defer mu.Unlock()
	if len(order) != 3 || order[0] != 0 || order[1] != 1 || order[2] != 2 {
		t.Errorf("grant order = %v, want [0 1 2]", order)
	}
}

func TestHeadOfLineBlocking(t *testing.T) {
	// A large waiter at the head must block a smaller waiter behind it,
	// even though the smaller one would otherwise fit (FR-7).
	s := New(2)
	s.TryAcquire(2)

	bigDone := make(chan struct{})
	smallDone := make(chan struct{})

	go func() {
		s.Acquire(context.Background(), 2) // big: needs both units
		close(bigDone)
		s.Release(2) // simulate big's work finishing, freeing the units
	}()
	time.Sleep(20 * time.Millisecond) // ensure big is queued first

	go func() {
		s.Acquire(context.Background(), 1) // small: would fit alone
		close(smallDone)
		s.Release(1)
	}()
	time.Sleep(20 * time.Millisecond)

	s.Release(1) // only 1 unit free: not enough for big, not offered to small either

	select {
	case <-smallDone:
		t.Fatal("small waiter was granted ahead of the queued big waiter")
	case <-time.After(50 * time.Millisecond):
	}

	s.Release(1) // now 2 units free: big goes first, then small
	<-bigDone
	<-smallDone
}

func TestCancelAtHeadWakesWaitersBehind(t *testing.T) {
	s := New(1)
	s.TryAcquire(1)

	ctx1, cancel1 := context.WithCancel(context.Background())
	headDone := make(chan error, 1)
	go func() { headDone <- s.Acquire(ctx1, 1) }()
	time.Sleep(20 * time.Millisecond)

	tailDone := make(chan error, 1)
	go func() { tailDone <- s.Acquire(context.Background(), 1) }()
	time.Sleep(20 * time.Millisecond)

	cancel1()

	if err := <-headDone; !errors.Is(err, context.Canceled) {
		t.Errorf("head Acquire = %v, want context.Canceled", err)
	}

	s.Release(1) // return the one unit that was never granted to the head waiter

	select {
	case err := <-tailDone:
		if err != nil {
			t.Errorf("tail Acquire = %v, want nil", err)
		}
	case <-time.After(time.Second):
		t.Fatal("waiter behind a cancelled head was never woken")
	}
}

func TestCancelAtMiddleAndTailDoNotLeakUnits(t *testing.T) {
	s := New(1)
	s.TryAcquire(1)

	ctxMid, cancelMid := context.WithCancel(context.Background())
	ctxTail, cancelTail := context.WithCancel(context.Background())

	headDone := make(chan error, 1)
	go func() { headDone <- s.Acquire(context.Background(), 1) }()
	time.Sleep(10 * time.Millisecond)

	midDone := make(chan error, 1)
	go func() { midDone <- s.Acquire(ctxMid, 1) }()
	time.Sleep(10 * time.Millisecond)

	tailDone := make(chan error, 1)
	go func() { tailDone <- s.Acquire(ctxTail, 1) }()
	time.Sleep(10 * time.Millisecond)

	cancelMid()
	cancelTail()

	if err := <-midDone; !errors.Is(err, context.Canceled) {
		t.Errorf("middle Acquire = %v, want context.Canceled", err)
	}
	if err := <-tailDone; !errors.Is(err, context.Canceled) {
		t.Errorf("tail Acquire = %v, want context.Canceled", err)
	}

	s.Release(1) // let head through
	if err := <-headDone; err != nil {
		t.Errorf("head Acquire = %v, want nil", err)
	}
	s.Release(1)

	if got := s.InUse(); got != 0 {
		t.Errorf("InUse() = %d after settling, want 0 (units leaked)", got)
	}
	if got := s.Waiters(); got != 0 {
		t.Errorf("Waiters() = %d after settling, want 0", got)
	}
}

func TestQueueFullRejectsImmediately(t *testing.T) {
	s := New(1, WithMaxWaiters(1))
	s.TryAcquire(1)

	blocked := make(chan struct{})
	go func() {
		s.Acquire(context.Background(), 1) // occupies the one queue slot
		close(blocked)
	}()
	time.Sleep(20 * time.Millisecond)

	err := s.Acquire(context.Background(), 1)
	if !errors.Is(err, ErrQueueFull) {
		t.Errorf("Acquire with full queue = %v, want ErrQueueFull", err)
	}

	s.Release(1)
	<-blocked
	s.Release(1)
}

func TestCapacitySnapshot(t *testing.T) {
	s := New(5)
	if got := s.Capacity(); got != 5 {
		t.Errorf("Capacity() = %d, want 5", got)
	}
}

func TestAcquirePermitPropagatesAcquireError(t *testing.T) {
	s := New(2)
	p, err := s.AcquirePermit(context.Background(), 3)
	if p != nil {
		t.Error("expected a nil permit on acquire failure")
	}
	if !errors.Is(err, ErrWeightExceedsCapacity) {
		t.Errorf("AcquirePermit error = %v, want ErrWeightExceedsCapacity", err)
	}
}

func TestGoPropagatesAcquireError(t *testing.T) {
	s := New(2)
	ran := false
	err := s.Go(context.Background(), 3, func(context.Context) { ran = true })
	if !errors.Is(err, ErrWeightExceedsCapacity) {
		t.Errorf("Go error = %v, want ErrWeightExceedsCapacity", err)
	}
	if ran {
		t.Error("fn must not run when acquisition fails")
	}
}

func TestPermitDoubleReleaseIsSafe(t *testing.T) {
	s := New(1)
	p, err := s.AcquirePermit(context.Background(), 1)
	if err != nil {
		t.Fatalf("AcquirePermit failed: %v", err)
	}
	p.Release()
	p.Release()
	if got := s.InUse(); got != 0 {
		t.Errorf("InUse() = %d, want 0 after double release", got)
	}
}

func TestGoReleasesOnPanic(t *testing.T) {
	// Go spawns `defer p.Release(); fn(ctx)`: defers run during panic
	// unwinding regardless of whether anything recovers, so the permit
	// is released even though fn panics. fn recovers internally here so
	// the test process itself doesn't crash, as an unrecovered goroutine
	// panic normally would (standard Go semantics, not sema's to catch).
	s := New(1)
	done := make(chan struct{})

	err := s.Go(context.Background(), 1, func(context.Context) {
		defer close(done)
		defer func() { recover() }()
		panic("boom")
	})
	if err != nil {
		t.Fatalf("Go failed: %v", err)
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("fn never ran")
	}
	// The permit's defer runs after fn returns to Go's goroutine wrapper;
	// give the scheduler a moment to get there.
	deadline := time.Now().Add(time.Second)
	for s.InUse() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := s.InUse(); got != 0 {
		t.Errorf("InUse() = %d, want 0 after panic", got)
	}
}

func TestHooksRunOutsideLock(t *testing.T) {
	var acquired, released int
	var rejected []error
	var mu sync.Mutex
	var s2 *Weighted

	s2 = New(1, WithName("test"), WithHooks(Hooks{
		OnAcquire: func(name string, n int64, waited time.Duration) {
			mu.Lock()
			acquired++
			mu.Unlock()
			// Calling back into the semaphore from the hook must not
			// deadlock: proof the hook runs outside the lock.
			s2.InUse()
		},
		OnRelease: func(name string, n int64) {
			mu.Lock()
			released++
			mu.Unlock()
			s2.InUse()
		},
		OnReject: func(name string, n int64, err error) {
			mu.Lock()
			rejected = append(rejected, err)
			mu.Unlock()
		},
	}))

	s2.TryAcquire(1)
	s2.Release(1)
	s2.Acquire(context.Background(), 5) // n > capacity: rejected

	mu.Lock()
	defer mu.Unlock()
	if acquired != 1 || released != 1 || len(rejected) != 1 {
		t.Errorf("acquired=%d released=%d rejected=%d, want 1,1,1", acquired, released, len(rejected))
	}
}

func TestNoGoroutineLeakAfterCancellation(t *testing.T) {
	// shortcut: a coarse NumGoroutine comparison instead of goleak
	// (keeps the core dependency-free). Upgrade to goleak in TestMain
	// if this ever flakes under CI load.
	before := runtime.NumGoroutine()

	s := New(1)
	s.TryAcquire(1)
	for i := 0; i < 20; i++ {
		ctx, cancel := context.WithTimeout(context.Background(), time.Millisecond)
		s.Acquire(ctx, 1)
		cancel()
	}
	s.Release(1)

	deadline := time.Now().Add(time.Second)
	for runtime.NumGoroutine() > before+2 && time.Now().Before(deadline) {
		time.Sleep(10 * time.Millisecond)
	}
	if got := runtime.NumGoroutine(); got > before+2 {
		t.Errorf("NumGoroutine() = %d, want <= %d (possible leak)", got, before+2)
	}
}
