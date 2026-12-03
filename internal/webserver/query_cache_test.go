package webserver

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestQueryCacheCoalescesAndExpires(t *testing.T) {
	var cache queryCache[int]
	var calls atomic.Int64
	entered, release := make(chan struct{}), make(chan struct{})
	fetch := func(context.Context) (int, error) {
		if calls.Add(1) == 1 {
			close(entered)
		}
		<-release
		return 42, nil
	}
	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Go(func() {
			got, err := cache.load(context.Background(), "run", 4, time.Minute, fetch)
			if err != nil || got != 42 {
				t.Errorf("cached result mismatch: %d %v", got, err)
			}
		})
	}
	<-entered
	close(release)
	wg.Wait()
	if calls.Load() != 1 {
		t.Fatal("concurrent refreshes recomputed the same query")
	}
	cache.mu.Lock()
	cache.entries["run"].expires = time.Time{}
	cache.mu.Unlock()
	if _, err := cache.load(context.Background(), "run", 4, time.Minute, fetch); err != nil || calls.Load() != 2 {
		t.Fatal("expired query result did not refresh")
	}
	for _, key := range []string{"a", "b", "c", "d", "e"} {
		if _, err := cache.load(context.Background(), key, 4, time.Minute, fetch); err != nil {
			t.Fatal(err)
		}
	}
	if len(cache.entries) > 4 {
		t.Fatal("cache exceeded its capacity")
	}
}

func TestQueryCacheCancellationAndFailure(t *testing.T) {
	var cache queryCache[int]
	entered, release := make(chan struct{}), make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		_, _ = cache.load(context.Background(), "ready", 1, time.Minute, func(context.Context) (int, error) { close(entered); <-release; return 1, nil })
	}()
	<-entered
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := cache.load(ctx, "ready", 1, time.Minute, func(context.Context) (int, error) { t.Error("cancelled waiter executed query"); return 0, nil }); !errors.Is(err, context.Canceled) {
		t.Fatal("waiter cancellation was lost")
	}
	close(release)
	<-done
	failure := errors.New("database unavailable")
	calls := 0
	fetch := func(context.Context) (int, error) { calls++; return 0, failure }
	for i := 0; i < 2; i++ {
		if _, err := cache.load(context.Background(), "failed", 1, time.Minute, fetch); !errors.Is(err, failure) {
			t.Fatal("cached failure lost")
		}
	}
	if calls != 1 {
		t.Fatal("failed probe was not briefly cached")
	}
	cache.mu.Lock()
	cache.entries["failed"].expires = time.Time{}
	cache.mu.Unlock()
	if _, err := cache.load(context.Background(), "failed", 1, time.Minute, func(context.Context) (int, error) { return 2, nil }); err != nil {
		t.Fatal("expired failure did not recover")
	}
	ctx, cancel = context.WithCancel(context.Background())
	if _, err := cache.load(ctx, "cancelled", 1, time.Minute, func(context.Context) (int, error) { cancel(); return 0, ctx.Err() }); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if _, ok := cache.entries["cancelled"]; ok {
		t.Fatal("client cancellation must not poison the cache")
	}
}

type readinessReader struct {
	ProjectReader
	HistoryReader
	ExportReader
	AdminReader
	calls [4]int
	err   error
}

func (r *readinessReader) Check(context.Context) error        { r.calls[0]++; return r.err }
func (r *readinessReader) CheckHistory(context.Context) error { r.calls[1]++; return r.err }
func (r *readinessReader) CheckExport(context.Context) error  { r.calls[2]++; return r.err }
func (r *readinessReader) CheckAdmin(context.Context) error   { r.calls[3]++; return r.err }

func TestReadinessCacheIncludesAllDependencies(t *testing.T) {
	r := &readinessReader{}
	var s *server
	h, err := NewHandler(r, false, func(value *server) { s = value })
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		if w := request(t, h, "GET", "/health/ready"); w.Code != 200 {
			t.Fatal(w.Body.String())
		}
	}
	for _, calls := range r.calls {
		if calls != 1 {
			t.Fatal("probe did not cache the complete dependency check")
		}
	}
	r.err = errors.New("database down")
	s.readyCache.mu.Lock()
	s.readyCache.entries["ready"].expires = time.Time{}
	s.readyCache.mu.Unlock()
	assertError(t, request(t, h, "GET", "/health/ready"), 503, "SERVICE_UNAVAILABLE")
	assertError(t, request(t, h, "GET", "/health/ready"), 503, "SERVICE_UNAVAILABLE")
	if r.calls[0] != 2 {
		t.Fatal("failed probe should be retried after expiry and then briefly cached")
	}
	r.err = nil
	s.readyCache.mu.Lock()
	s.readyCache.entries["ready"].expires = time.Time{}
	s.readyCache.mu.Unlock()
	if w := request(t, h, "GET", "/health/ready"); w.Code != 200 {
		t.Fatal("probe failed to recover")
	}
}
