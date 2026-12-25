package web

import (
	"context"
	"errors"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/web"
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

func TestQueryCachePanicUnblocksWaiters(t *testing.T) {
	var cache queryCache[int]
	entered, release := make(chan struct{}), make(chan struct{})
	panicked := make(chan any, 1)
	go func() {
		defer func() { panicked <- recover() }()
		_, _ = cache.load(context.Background(), "ready", 1, time.Minute, func(context.Context) (int, error) {
			close(entered)
			<-release
			panic("dependency panic")
		})
	}()
	<-entered
	cache.mu.Lock()
	wait := cache.entries["ready"].loading
	cache.mu.Unlock()
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	completed := make(chan error, 1)
	go func() {
		value, err := cache.load(ctx, "ready", 1, time.Minute, func(context.Context) (int, error) { return 42, nil })
		if err == nil && value != 42 {
			err = errors.New("recovered cache returned an incorrect value")
		}
		completed <- err
	}()
	close(release)
	if got := <-panicked; got != "dependency panic" {
		t.Fatalf("panic must propagate to the caller, got %v", got)
	}
	select {
	case <-wait:
	default:
		t.Fatal("panic left the cache loading channel open")
	}
	if err := <-completed; err != nil {
		t.Fatalf("waiter did not recover after the dependency panic: %v", err)
	}
}

func TestQueryCacheClientDeadlineIsNotCached(t *testing.T) {
	var cache queryCache[int]
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Millisecond)
	defer cancel()
	_, err := cache.load(ctx, "ready", 1, time.Minute, func(ctx context.Context) (int, error) {
		<-ctx.Done()
		return 0, ctx.Err()
	})
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	value, err := cache.load(t.Context(), "ready", 1, time.Minute, func(context.Context) (int, error) { return 42, nil })
	if err != nil || value != 42 {
		t.Fatal("a client deadline must not leave a cached dependency failure")
	}
}

type timeoutQueryReader struct {
	*readinessReader
	checkCalls, statsCalls int
}

func (r *timeoutQueryReader) Check(ctx context.Context) error {
	r.checkCalls++
	<-ctx.Done()
	return ctx.Err()
}

func (r *timeoutQueryReader) GetRunRequestStats(ctx context.Context, id string) (api.GetRunRequestStatsResponse, error) {
	r.statsCalls++
	<-ctx.Done()
	return api.GetRunRequestStatsResponse{}, ctx.Err()
}

func TestServerQueryTimeoutsAreBrieflyCached(t *testing.T) {
	reader := &timeoutQueryReader{readinessReader: &readinessReader{}}
	authorizer, err := NewTokenAuthorizer("test-admin-secret")
	if err != nil {
		t.Fatal(err)
	}
	var s *server
	handler, err := testHandler(reader, false, WithAdminAuthorizer(authorizer), WithExecutorReports(reader), func(value *server) {
		s = value
		s.queryTimeout = 10 * time.Millisecond
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, path, key string
		calls           *int
	}{
		{"readiness", "/health/ready", "ready", &reader.checkCalls},
		{"request stats", "/api/v1/admin/collection-runs/" + run1 + "/request-stats", run1, &reader.statsCalls},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for range 2 {
				r := httptest.NewRequest("GET", tc.path, nil)
				r.Header.Set("Authorization", "Bearer test-admin-secret")
				w := httptest.NewRecorder()
				handler.ServeHTTP(w, r)
				assertError(t, w, 503, "SERVICE_UNAVAILABLE")
			}
			if *tc.calls != 1 {
				t.Fatalf("server timeout triggered %d queries instead of one", *tc.calls)
			}
			var expires time.Time
			if tc.key == "ready" {
				expires = s.readyCache.entries[tc.key].expires
			} else {
				expires = s.statsCache.entries[tc.key].expires
			}
			if remaining := time.Until(expires); remaining <= 0 || remaining > time.Second {
				t.Fatalf("expected a one-second failure cache, remaining=%s", remaining)
			}
		})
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
	ArchiveEventsReader
	calls      [4]int
	archiveErr error
}

func (r *readinessReader) Check(context.Context) error        { r.calls[0]++; return nil }
func (r *readinessReader) CheckHistory(context.Context) error { r.calls[1]++; return nil }
func (r *readinessReader) CheckExport(context.Context) error  { r.calls[2]++; return nil }
func (r *readinessReader) CheckArchiveEvents(context.Context) error {
	r.calls[3]++
	return r.archiveErr
}

func TestReadinessCacheIncludesAllDependencies(t *testing.T) {
	r := &readinessReader{}
	var s *server
	ports := testPorts(r, nil)
	ports.ArchiveEvents = r
	h, err := newHandler(ports, false, false, func(value *server) { s = value })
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
	r.archiveErr = errors.New("archive events dependency unavailable")
	s.readyCache.mu.Lock()
	s.readyCache.entries["ready"].expires = time.Time{}
	s.readyCache.mu.Unlock()
	assertError(t, request(t, h, "GET", "/health/ready"), 503, "SERVICE_UNAVAILABLE")
	assertError(t, request(t, h, "GET", "/health/ready"), 503, "SERVICE_UNAVAILABLE")
	if r.calls[3] != 2 {
		t.Fatal("failed probe should be retried after expiry and then briefly cached")
	}
	r.archiveErr = nil
	s.readyCache.mu.Lock()
	s.readyCache.entries["ready"].expires = time.Time{}
	s.readyCache.mu.Unlock()
	if w := request(t, h, "GET", "/health/ready"); w.Code != 200 {
		t.Fatal("probe failed to recover")
	}
}
