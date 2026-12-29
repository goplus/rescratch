package collect

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/upstream"
)

func TestRateGateSharesRetryAfterAcrossWorkers(t *testing.T) {
	gate, err := NewRateGate(10)
	if err != nil {
		t.Fatal(err)
	}
	if err = gate.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC().Truncate(time.Second)
	delay := upstream.RetryAfter(now.Add(time.Minute).Format(http.TimeFormat), now)
	if delay != time.Minute {
		t.Fatalf("Retry-After date parsed as %s", delay)
	}
	status := int16(http.StatusTooManyRequests)
	attempt := upstream.RequestAttempt{HTTPStatus: &status, RequestedAt: time.Now()}
	event := gate.Observe(attempt, delay)
	gate.Observe(attempt, delay)
	if gate.interval != 200*time.Millisecond || event == nil || event.NewRPS != 5 {
		t.Fatalf("429 did not halve rate: %s", gate.interval)
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Millisecond)
	defer cancel()
	if err = gate.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("request during Retry-After: %v", err)
	}
	if time.Until(gate.blockedUntil) < 30*time.Second {
		t.Fatal("Retry-After not applied globally")
	}
}

func TestScratchIgnoresInvalidRetryAfter(t *testing.T) {
	now := time.Now().UTC()
	if got := upstream.RetryAfter(now.Add(48*time.Hour).Format(http.TimeFormat), now); got != 0 {
		t.Fatalf("accepted out-of-range HTTP date: %s", got)
	}
	for _, tc := range []struct {
		status int
		header string
	}{
		{http.StatusForbidden, "3600"},
		{http.StatusNotFound, "3600"},
		{http.StatusTooManyRequests, "999999999999999999999999999"},
		{http.StatusServiceUnavailable, "86401"},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Retry-After", tc.header)
			w.WriteHeader(tc.status)
		}))
		gate, err := NewRateGate(1000)
		if err != nil {
			server.Close()
			t.Fatal(err)
		}
		var audited int
		scratch := upstream.New(upstream.Config{
			Client:   server.Client(),
			Gate:     gate,
			Attempts: 1,
			MaxBytes: 100,
		}, func(_ context.Context, a upstream.RequestAttempt) error {
			if a.HTTPStatus == nil || int(*a.HTTPStatus) != tc.status || a.Succeeded {
				t.Errorf("unexpected audit: %+v", a)
			}
			audited++
			return nil
		})
		reply, err := scratch.Get(t.Context(), upstream.RequestKey{}, archiveapi.EndpointMetadata, "project:1", server.URL, nil)
		server.Close()
		if err != nil || reply.Status != tc.status || audited != 1 || !gate.blockedUntil.IsZero() {
			t.Fatalf("status %d with Retry-After %q: reply = %v, audited = %d, blocked until = %v, err = %v",
				tc.status, tc.header, reply.Status, audited, gate.blockedUntil, err)
		}
	}
}

func TestScratchProjectRejectsUntrustedEndpoint(t *testing.T) {
	var requests atomic.Int32
	handler := http.HandlerFunc(func(http.ResponseWriter, *http.Request) { requests.Add(1) })
	plaintext := httptest.NewServer(handler)
	defer plaintext.Close()
	tls := httptest.NewTLSServer(handler)
	defer tls.Close()
	for _, tc := range []struct{ address, allowedHost string }{
		{plaintext.URL, "127.0.0.1"},
		{tls.URL, ""},
	} {
		scratch := upstream.New(upstream.Config{
			Endpoints: upstream.Endpoints{Project: tc.address, ProjectHost: tc.allowedHost},
			Client:    tls.Client(),
			Gate:      &testGate{},
			Attempts:  1,
			MaxBytes:  100,
		}, func(context.Context, upstream.RequestAttempt) error { return nil })
		_, err := scratch.Project(t.Context(), upstream.RequestKey{Project: 1}, &upstream.CheckedScratchMetadata{Token: "test-token"})
		if err == nil || requests.Load() != 0 {
			t.Fatalf("untrusted project URL issued %d requests, err = %v", requests.Load(), err)
		}
	}
}

func TestScratchLongRetryAfterStopsAfterAudit(t *testing.T) {
	gate, err := NewRateGate(10)
	if err != nil {
		t.Fatal(err)
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Retry-After", "3600")
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer server.Close()
	var attempts []upstream.RequestAttempt
	scratch := upstream.New(upstream.Config{
		Client:   server.Client(),
		Gate:     gate,
		Attempts: 2,
		MaxBytes: 100,
	}, func(_ context.Context, attempt upstream.RequestAttempt) error {
		attempts = append(attempts, attempt)
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err = scratch.Get(upstream.WithMeasure(ctx, measure), upstream.RequestKey{}, archiveapi.EndpointMetadata, "project:1", server.URL, nil)
	var retry *upstream.RetryAfterError
	if !errors.As(err, &retry) || time.Until(retry.ResumeAt) < 59*time.Minute ||
		len(attempts) != 1 || attempts[0].ErrorCode == nil || *attempts[0].ErrorCode != "UPSTREAM_HTTP_429" {
		t.Fatalf("long Retry-After: error = %v, attempts = %+v", err, attempts)
	}
	if err := gate.Wait(ctx); !errors.As(err, &retry) {
		t.Fatalf("another worker can proceed during the pause: %v", err)
	}
}

func TestRateGateRecoveryIsBounded(t *testing.T) {
	g, err := NewRateGate(3)
	if err != nil {
		t.Fatal(err)
	}
	status := int16(429)
	a := upstream.RequestAttempt{HTTPStatus: &status, RequestedAt: time.Now()}
	g.Observe(a, time.Minute)
	status = 200
	if g.Observe(a, 0) != nil || g.recoverAfter.Before(g.blockedUntil.Add(30*time.Second)) {
		t.Fatal("early recovery")
	}
	g.blockedUntil = time.Time{}
	g.recoverAfter = time.Now()
	a.RequestedAt = g.recoverAfter.Add(-time.Second)
	if g.Observe(a, 0) != nil {
		t.Fatal("stale response")
	}
	a.RequestedAt = time.Now()
	ev := g.Observe(a, 0)
	if ev == nil || ev.Action != archiveapi.ControlActionResume || ev.NewRPS > 3 || g.interval != g.startup || g.Observe(a, 0) != nil {
		t.Fatal(ev)
	}
}
