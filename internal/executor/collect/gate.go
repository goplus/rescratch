package collect

import (
	"context"
	"errors"
	"math"
	"net/http"
	"sync"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/executor/upstream"
)

const maxThrottleInterval = 10 * time.Second

type RateGate struct {
	mu                sync.Mutex
	interval, startup time.Duration
	recoverAfter      time.Time
	last              time.Time
	blockedUntil      time.Time
	throttledAt       time.Time
	changed           chan struct{}
}

func NewRateGate(rps float64) (*RateGate, error) {
	ns := float64(time.Second) / rps
	if rps <= 0 || math.IsNaN(rps) || math.IsInf(rps, 0) || ns >= float64(math.MaxInt64) {
		return nil, errors.New("invalid Scratch request rate")
	}
	interval := max(time.Nanosecond, time.Duration(math.Ceil(ns)))
	return &RateGate{interval: interval, startup: interval, changed: make(chan struct{})}, nil
}

func (g *RateGate) Wait(ctx context.Context) error {
	for ctx.Err() == nil {
		g.mu.Lock()
		now := time.Now()
		if g.blockedUntil.Sub(now) > upstream.MaxInlineRetryAfter {
			until := g.blockedUntil
			g.mu.Unlock()
			return &upstream.RetryAfterError{ResumeAt: until}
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

func (g *RateGate) Observe(attempt upstream.RequestAttempt, retryAfter time.Duration) *upstream.ControlEvent {
	if attempt.HTTPStatus == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	now := time.Now()
	var event *upstream.ControlEvent
	if *attempt.HTTPStatus == http.StatusTooManyRequests && attempt.RequestedAt.After(g.throttledAt) &&
		now.Sub(g.throttledAt) >= g.interval && g.interval < maxThrottleInterval {
		previous := g.interval
		g.interval = min(2*g.interval, maxThrottleInterval)
		g.throttledAt = now
		event = &upstream.ControlEvent{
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
	// 每次 429 都延后恢复，包括已达到最大退让间隔的情况。忽略限流前发出的迟到成功。
	if *attempt.HTTPStatus == http.StatusTooManyRequests {
		g.recoverAfter = now.Add(30 * time.Second)
		if g.blockedUntil.After(now) {
			g.recoverAfter = g.blockedUntil.Add(30 * time.Second)
		}
	} else if *attempt.HTTPStatus >= 200 && *attempt.HTTPStatus < 300 && g.interval > g.startup &&
		!attempt.RequestedAt.Before(g.recoverAfter) && !now.Before(g.blockedUntil) {
		previous := g.interval
		g.interval = max(g.startup, g.interval/2)
		g.recoverAfter = now.Add(30 * time.Second)
		event = &upstream.ControlEvent{At: now.UTC(), Action: archiveapi.ControlActionResume, Reason: "UPSTREAM_RATE_RECOVERY", PreviousRPS: float64(time.Second) / float64(previous), NewRPS: float64(time.Second) / float64(g.interval)}
	}
	return event
}
