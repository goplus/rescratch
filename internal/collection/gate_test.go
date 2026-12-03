package collection

import (
	"context"
	"errors"
	"net/http"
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
	gate.Observe(model.RequestAttempt{HTTPStatus: &status}, delay)
	if gate.interval != 200*time.Millisecond {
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
