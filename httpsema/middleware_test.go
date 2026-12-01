package httpsema

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"sema"
)

func TestMiddlewareAcceptsUnderCapacity(t *testing.T) {
	sem := sema.New(2)
	called := false
	h := Middleware(sem)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if !called {
		t.Error("handler was not called")
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
	if got := sem.InUse(); got != 0 {
		t.Errorf("InUse() = %d after request, want 0 (not released)", got)
	}
}

func TestMiddlewareRejectsWhenSaturated(t *testing.T) {
	sem := sema.New(1)
	h := Middleware(sem, WithMaxWait(20*time.Millisecond))(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	sem.TryAcquire(1) // saturate it from outside the handler

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusServiceUnavailable {
		t.Errorf("status = %d, want 503", rec.Code)
	}
	if rec.Header().Get("Retry-After") == "" {
		t.Error("missing Retry-After header on 503")
	}
}

func TestMiddlewareRejectsWeightTooLarge(t *testing.T) {
	sem := sema.New(1)
	h := Middleware(sem, WithWeight(func(*http.Request) int64 { return 2 }))(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) }),
	)

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Errorf("status = %d, want 413", rec.Code)
	}
}

func TestMiddlewareSkip(t *testing.T) {
	sem := sema.New(1)
	sem.TryAcquire(1) // saturate it

	called := false
	h := Middleware(sem,
		WithSkip(func(r *http.Request) bool { return r.URL.Path == "/healthz" }),
	)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusOK)
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/healthz", nil))

	if !called {
		t.Error("skipped request did not reach the handler")
	}
	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
}

func TestMiddlewareReleasesAfterHandler(t *testing.T) {
	sem := sema.New(1)
	h := Middleware(sem)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if got := sem.InUse(); got != 1 {
			t.Errorf("InUse() during handler = %d, want 1", got)
		}
		w.WriteHeader(http.StatusOK)
	}))

	h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, "/", nil))

	if got := sem.InUse(); got != 0 {
		t.Errorf("InUse() after handler = %d, want 0", got)
	}
}

// fakeSemaphore proves the adapter depends only on the sema.Semaphore
// port, not on the concrete *sema.Weighted type.
type fakeSemaphore struct {
	acquireErr error
	released   int64
}

func (f *fakeSemaphore) Acquire(ctx context.Context, n int64) error { return f.acquireErr }
func (f *fakeSemaphore) TryAcquire(n int64) bool                    { return f.acquireErr == nil }
func (f *fakeSemaphore) Release(n int64)                            { f.released += n }
func (f *fakeSemaphore) AcquireTimeout(ctx context.Context, n int64, d time.Duration) error {
	return f.acquireErr
}

func TestMiddlewareWorksAgainstFakeSemaphorePort(t *testing.T) {
	fake := &fakeSemaphore{}
	h := Middleware(fake)(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))

	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))

	if rec.Code != http.StatusOK {
		t.Errorf("status = %d, want 200", rec.Code)
	}
	if fake.released != 1 {
		t.Errorf("released = %d, want 1", fake.released)
	}
}

func TestMiddlewareSyntheticOverload(t *testing.T) {
	// Integration-style check: many concurrent requests against a small
	// capacity must all resolve to either 200 or 503, never hang or
	// crash, and capacity must fully drain afterwards.
	sem := sema.New(4, sema.WithMaxWaiters(8))
	srv := httptest.NewServer(Middleware(sem, WithMaxWait(100*time.Millisecond))(
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			time.Sleep(5 * time.Millisecond)
			w.WriteHeader(http.StatusOK)
		}),
	))
	defer srv.Close()

	const n = 50
	results := make(chan int, n)
	for i := 0; i < n; i++ {
		go func() {
			resp, err := http.Get(srv.URL)
			if err != nil {
				results <- -1
				return
			}
			defer resp.Body.Close()
			results <- resp.StatusCode
		}()
	}

	var ok, busy int
	for i := 0; i < n; i++ {
		switch <-results {
		case http.StatusOK:
			ok++
		case http.StatusServiceUnavailable:
			busy++
		default:
			t.Error("request errored or returned an unexpected status")
		}
	}
	if ok == 0 {
		t.Error("no requests succeeded under synthetic overload")
	}
	if ok+busy != n {
		t.Errorf("ok+busy = %d, want %d", ok+busy, n)
	}

	deadline := time.Now().Add(time.Second)
	for sem.InUse() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := sem.InUse(); got != 0 {
		t.Errorf("InUse() = %d after load settles, want 0", got)
	}
}
