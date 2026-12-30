package hplb

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func testRequest(t *testing.T, ctx context.Context, method string, body io.Reader) *http.Request {
	t.Helper()
	req, err := http.NewRequestWithContext(ctx, method, "http://hplb.invalid/test", body)
	if err != nil {
		t.Fatal(err)
	}
	return req
}

func testResponse() *http.Response {
	return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("ok"))}
}

func eventually(t *testing.T, timeout time.Duration, check func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if check() {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("condition did not become true")
}

func TestTransportAdmissionAndBodyRelease(t *testing.T) {
	tr, err := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(), nil
	}), Config{MaxInFlight: 2})
	if err != nil {
		t.Fatal(err)
	}
	responses := make(chan *http.Response, 3)
	for range 3 {
		go func() {
			response, err := tr.RoundTrip(testRequest(t, context.Background(), http.MethodGet, nil))
			if err != nil {
				return
			}
			responses <- response
		}()
	}
	var held []*http.Response
	eventually(t, time.Second, func() bool {
		for len(held) < 2 {
			select {
			case response := <-responses:
				held = append(held, response)
			default:
				return false
			}
		}
		snapshot := tr.Snapshot()
		return snapshot.InFlight == 2 && snapshot.Queued == 1
	})
	if err := held[0].Body.Close(); err != nil {
		t.Fatal(err)
	}
	var third *http.Response
	select {
	case third = <-responses:
	case <-time.After(time.Second):
		t.Fatal("third request did not enter after a body was closed")
	}
	if third == nil {
		t.Fatal("third response is nil")
	}
	if err := held[1].Body.Close(); err != nil {
		t.Fatal(err)
	}
	if err := third.Body.Close(); err != nil {
		t.Fatal(err)
	}
	eventually(t, time.Second, func() bool { return tr.Snapshot().InFlight == 0 })
}

func TestClassAdmissionAndSnapshot(t *testing.T) {
	tr, err := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(), nil
	}), Config{
		MaxInFlight:   3,
		GlobalRateBPS: 100,
		Classes: map[Class]ClassConfig{
			ClassScheduler: {MaxInFlight: 1, RateBPS: 50, BurstBytes: 20},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	first := make(chan *http.Response, 1)
	second := make(chan *http.Response, 1)
	go func() {
		response, _ := tr.RoundTrip(WithClass(testRequest(t, context.Background(), http.MethodGet, nil), ClassScheduler))
		first <- response
	}()
	eventually(t, time.Second, func() bool { return tr.Snapshot().Classes[ClassScheduler].InFlight == 1 })
	go func() {
		response, _ := tr.RoundTrip(WithClass(testRequest(t, context.Background(), http.MethodGet, nil), ClassScheduler))
		second <- response
	}()
	eventually(t, time.Second, func() bool { return tr.Snapshot().Classes[ClassScheduler].Queued == 1 })
	if got := tr.Snapshot().Classes[ClassScheduler]; got.MaxInFlight != 1 || got.RateBPS != 50 || got.BurstBytes != 20 {
		t.Fatalf("scheduler snapshot = %+v", got)
	}
	if response := <-first; response == nil {
		t.Fatal("first response is nil")
	} else if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	select {
	case response := <-second:
		if err := response.Body.Close(); err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("second class request did not enter")
	}
}

func TestRequestBodyRateLimit(t *testing.T) {
	var elapsed time.Duration
	tr, err := NewTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		start := time.Now()
		body, err := io.ReadAll(req.Body)
		elapsed = time.Since(start)
		if err != nil || len(body) != 200 {
			return nil, errors.New("request body was not read")
		}
		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
	}), Config{MaxInFlight: 1, DefaultRateBPS: 10000, RequestBurstBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	request := testRequest(t, context.Background(), http.MethodPost, strings.NewReader(strings.Repeat("x", 200)))
	if _, err := tr.RoundTrip(request); err != nil {
		t.Fatal(err)
	}
	if elapsed < 5*time.Millisecond {
		t.Fatalf("request body was not paced, elapsed %s", elapsed)
	}
}

func TestResponseBodyRateLimit(t *testing.T) {
	tr, err := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", 200)))}, nil
	}), Config{MaxInFlight: 1, DefaultRateBPS: 10000, RequestBurstBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	response, err := tr.RoundTrip(testRequest(t, context.Background(), http.MethodGet, nil))
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	body, err := io.ReadAll(response.Body)
	elapsed := time.Since(start)
	if err != nil || len(body) != 200 {
		t.Fatalf("read body len=%d err=%v", len(body), err)
	}
	if elapsed < 5*time.Millisecond {
		t.Fatalf("response body was not paced, elapsed %s", elapsed)
	}
	if snapshot := tr.Snapshot(); snapshot.InFlight != 0 {
		t.Fatalf("permit was not released after EOF: %+v", snapshot)
	}
}

func TestCancellationReleasesResponsePermit(t *testing.T) {
	tr, err := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader(strings.Repeat("x", 200)))}, nil
	}), Config{MaxInFlight: 1, DefaultRateBPS: 10000, RequestBurstBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	response, err := tr.RoundTrip(testRequest(t, ctx, http.MethodGet, nil))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := response.Body.Read(make([]byte, 100)); err != nil {
		t.Fatal(err)
	}
	cancel()
	_, err = response.Body.Read(make([]byte, 100))
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("second read error = %v", err)
	}
	if snapshot := tr.Snapshot(); snapshot.InFlight != 0 {
		t.Fatalf("permit was not released after cancellation: %+v", snapshot)
	}
}

func TestWaitPermitIsPreflightOnly(t *testing.T) {
	tr, err := NewTransport(roundTripFunc(func(*http.Request) (*http.Response, error) {
		return testResponse(), nil
	}), Config{MaxInFlight: 1})
	if err != nil {
		t.Fatal(err)
	}
	response, err := tr.RoundTrip(testRequest(t, context.Background(), http.MethodGet, nil))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := tr.WaitPermit(ctx, ClassScratch); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("WaitPermit error = %v", err)
	}
	if err := response.Body.Close(); err != nil {
		t.Fatal(err)
	}
	if err := tr.WaitPermit(context.Background(), ClassScratch); err != nil {
		t.Fatal(err)
	}
	if got := tr.Snapshot().InFlight; got != 0 {
		t.Fatalf("WaitPermit reserved a permit: %d", got)
	}
}

func TestInvalidConfigAndClass(t *testing.T) {
	if _, err := NewTransport(nil, Config{}); !errors.Is(err, ErrInvalidConfig) {
		t.Fatalf("invalid config error = %v", err)
	}
	request := testRequest(t, context.Background(), http.MethodGet, nil)
	if got := ClassOf(WithClass(request, ClassArchive)); got != ClassArchive {
		t.Fatalf("class = %q", got)
	}
	if got := ClassOf(WithClass(request, "")); got != ClassScratch {
		t.Fatalf("empty class = %q", got)
	}
}

func TestClassTransportAssignsClass(t *testing.T) {
	base := roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if got := ClassOf(req); got != ClassArchive {
			return nil, errors.New("unexpected class: " + string(got))
		}
		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, nil
	})
	client := ClassTransport{Base: base, Class: ClassArchive}
	if _, err := client.RoundTrip(testRequest(t, context.Background(), http.MethodGet, nil)); err != nil {
		t.Fatal(err)
	}
}

func TestGetBodyIsWrapped(t *testing.T) {
	var mu sync.Mutex
	var reads int
	tr, err := NewTransport(roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if req.GetBody == nil {
			return nil, errors.New("GetBody was lost")
		}
		body, err := req.GetBody()
		if err != nil {
			return nil, err
		}
		defer body.Close()
		_, err = io.Copy(io.Discard, body)
		mu.Lock()
		reads++
		mu.Unlock()
		return &http.Response{StatusCode: http.StatusNoContent, Body: http.NoBody}, err
	}), Config{MaxInFlight: 1, DefaultRateBPS: 10000, RequestBurstBytes: 100})
	if err != nil {
		t.Fatal(err)
	}
	request := testRequest(t, context.Background(), http.MethodPost, strings.NewReader(strings.Repeat("x", 100)))
	if _, err := tr.RoundTrip(request); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if reads != 1 {
		t.Fatalf("GetBody reads = %d", reads)
	}
}
