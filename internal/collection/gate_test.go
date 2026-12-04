package collection

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/goplus/rescratch/model"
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
	delay := retryAfter(now.Add(time.Minute).Format(http.TimeFormat), now)
	if delay != time.Minute {
		t.Fatalf("Retry-After date parsed as %s", delay)
	}
	status := int16(http.StatusTooManyRequests)
	attempt := model.RequestAttempt{HTTPStatus: &status, RequestedAt: time.Now()}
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
	if got := retryAfter(now.Add(48*time.Hour).Format(http.TimeFormat), now); got != 0 {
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
		scratch := Scratch{Client: server.Client(), Gate: gate, Attempts: 1, MaxBytes: 100,
			Audit: func(_ context.Context, a model.RequestAttempt) error {
				if a.HTTPStatus == nil || int(*a.HTTPStatus) != tc.status || a.Succeeded {
					t.Errorf("unexpected audit: %+v", a)
				}
				audited++
				return nil
			},
		}
		reply, err := scratch.get(t.Context(), requestKey{}, model.EndpointMetadata, "project:1", server.URL, nil)
		server.Close()
		if err != nil || reply.status != tc.status || audited != 1 || !gate.blockedUntil.IsZero() {
			t.Fatalf("status %d with Retry-After %q: reply = %v, audited = %d, blocked until = %v, err = %v",
				tc.status, tc.header, reply.status, audited, gate.blockedUntil, err)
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
		scratch := Scratch{ProjectURL: tc.address, ProjectHost: tc.allowedHost, Client: tls.Client(),
			Gate: &testGate{}, Attempts: 1, MaxBytes: 100,
			Audit: func(context.Context, model.RequestAttempt) error { return nil },
		}
		_, err := scratch.project(t.Context(), requestKey{project: 1}, &CheckedScratchMetadata{token: "test-token"})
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
	var attempts []model.RequestAttempt
	scratch := Scratch{Client: server.Client(), Gate: gate, Attempts: 2, MaxBytes: 100,
		Audit: func(_ context.Context, attempt model.RequestAttempt) error {
			attempts = append(attempts, attempt)
			return nil
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()
	_, err = scratch.get(ctx, requestKey{}, model.EndpointMetadata, "project:1", server.URL, nil)
	var retry *RetryAfterError
	if !errors.As(err, &retry) || time.Until(retry.ResumeAt) < 59*time.Minute ||
		len(attempts) != 1 || attempts[0].ErrorCode == nil || *attempts[0].ErrorCode != "UPSTREAM_HTTP_429" {
		t.Fatalf("long Retry-After: error = %v, attempts = %+v", err, attempts)
	}
	if err := gate.Wait(ctx); !errors.As(err, &retry) {
		t.Fatalf("another worker can proceed during the pause: %v", err)
	}
}

func TestScratchPausesRoundOnFirst429(t *testing.T) {
	for _, header := range []string{"", "5"} {
		t.Run("Retry-After="+header, func(t *testing.T) {
			ctx, cancel := context.WithCancelCause(t.Context())
			defer cancel(nil)
			var requests, audited atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests.Add(1)
				if r.URL.Path == "/asset" {
					w.Header().Set("Retry-After", header)
					w.WriteHeader(http.StatusTooManyRequests)
				}
			}))
			defer server.Close()
			asset, err := NewRateGate(900)
			if err != nil {
				t.Fatal(err)
			}
			metadata, err := NewRateGate(0.1)
			if err != nil {
				t.Fatal(err)
			}
			if err := metadata.Wait(ctx); err != nil {
				t.Fatal(err)
			}
			scratch := Scratch{
				Client: server.Client(), Attempts: 3, MaxBytes: 100,
				EndpointGates: map[model.EndpointKind]RequestGate{
					model.EndpointAsset: asset, model.EndpointMetadata: metadata,
				},
				PauseOnRateLimit: true,
				observePause: func(until time.Time) {
					cancel(&RetryAfterError{ResumeAt: until})
				},
				Audit: func(ctx context.Context, attempt model.RequestAttempt) error {
					if ctx.Err() != nil || attempt.HTTPStatus == nil || *attempt.HTTPStatus != http.StatusTooManyRequests {
						t.Errorf("unexpected audit attempt: %+v, context error: %v", attempt, ctx.Err())
					}
					audited.Add(1)
					return nil
				},
			}
			other := make(chan error, 1)
			go func() {
				_, err := scratch.get(ctx, requestKey{}, model.EndpointMetadata, "project:2", server.URL+"/metadata", nil)
				other <- err
			}()
			_, err = scratch.get(ctx, requestKey{}, model.EndpointAsset, "asset:1", server.URL+"/asset", nil)
			var pause *RetryAfterError
			if !errors.As(err, &pause) || requests.Load() != 1 || audited.Load() != 1 {
				t.Fatalf("pause = %v, requests = %d, audited = %d", err, requests.Load(), audited.Load())
			}
			if header != "" && time.Until(pause.ResumeAt) < 4*time.Second {
				t.Fatalf("Retry-After was not applied: %v", pause.ResumeAt)
			}
			if err := <-other; !errors.Is(err, context.Canceled) {
				t.Fatalf("metadata request continued after asset CDN returned 429: %v", err)
			}
		})
	}
}
