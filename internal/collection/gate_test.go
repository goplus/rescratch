package collection

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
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
