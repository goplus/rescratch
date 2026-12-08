package collection

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sync"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	runmodel "github.com/goplus/rescratch/internal/syncserver/run"
)

const maxInlineRetryAfter = 10 * time.Minute
const maxThrottleInterval = 10 * time.Second

type RetryAfterError struct {
	ResumeAt time.Time
}

func (e *RetryAfterError) Error() string {
	return fmt.Sprintf("Scratch requested a pause until %s", e.ResumeAt.UTC().Format(time.RFC3339))
}

type RateGate struct {
	mu           sync.Mutex
	interval     time.Duration
	last         time.Time
	blockedUntil time.Time
	throttledAt  time.Time
	changed      chan struct{}
}

func NewRateGate(rps float64) (*RateGate, error) {
	ns := float64(time.Second) / rps
	if rps <= 0 || math.IsNaN(rps) || math.IsInf(rps, 0) || ns >= float64(math.MaxInt64) {
		return nil, errors.New("invalid Scratch request rate")
	}
	return &RateGate{interval: max(time.Nanosecond, time.Duration(ns)), changed: make(chan struct{})}, nil
}

func (g *RateGate) Wait(ctx context.Context) error {
	for ctx.Err() == nil {
		g.mu.Lock()
		now := time.Now()
		if g.blockedUntil.Sub(now) > maxInlineRetryAfter {
			until := g.blockedUntil
			g.mu.Unlock()
			return &RetryAfterError{ResumeAt: until}
		}
		delay := max(g.last.Add(g.interval).Sub(now), g.blockedUntil.Sub(now))
		if delay <= 0 {
			g.last = now
			g.mu.Unlock()
			return nil
		}
		changed := g.changed
		g.mu.Unlock()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		case <-changed:
			timer.Stop()
		}
	}
	return ctx.Err()
}

func (g *RateGate) Observe(attempt runmodel.RequestAttempt, retryAfter time.Duration) *runmodel.ControlEvent {
	if attempt.HTTPStatus == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	var event *runmodel.ControlEvent
	if *attempt.HTTPStatus == http.StatusTooManyRequests && attempt.RequestedAt.After(g.throttledAt) &&
		now.Sub(g.throttledAt) >= g.interval && g.interval < maxThrottleInterval {
		previous := g.interval
		g.interval = min(2*g.interval, maxThrottleInterval)
		g.throttledAt = now
		event = &runmodel.ControlEvent{
			At: now.UTC(), Action: archiveapi.ControlActionThrottle, Reason: "UPSTREAM_HTTP_429",
			PreviousRPS: float64(time.Second) / float64(previous), NewRPS: float64(time.Second) / float64(g.interval),
		}
	}
	if retryAfter > 0 {
		until := now.Add(retryAfter)
		if until.After(g.blockedUntil) {
			g.blockedUntil = until
			close(g.changed)
			g.changed = make(chan struct{})
		}
	}
	return event
}
