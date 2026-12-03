package collection

import (
	"context"
	"errors"
	"math"
	"net/http"
	"sync"
	"time"

	"github.com/goplus/rescratch/model"
)

type RateGate struct {
	mu           sync.Mutex
	interval     time.Duration
	last         time.Time
	blockedUntil time.Time
}

func NewRateGate(rps float64) (*RateGate, error) {
	ns := float64(time.Second) / rps
	if rps <= 0 || math.IsNaN(rps) || math.IsInf(rps, 0) || ns >= float64(math.MaxInt64) {
		return nil, errors.New("invalid Scratch request rate")
	}
	return &RateGate{interval: max(time.Nanosecond, time.Duration(ns))}, nil
}

func (g *RateGate) Wait(ctx context.Context) error {
	for ctx.Err() == nil {
		g.mu.Lock()
		now := time.Now()
		delay := max(g.last.Add(g.interval).Sub(now), g.blockedUntil.Sub(now))
		if delay <= 0 {
			g.last = now
			g.mu.Unlock()
			return nil
		}
		g.mu.Unlock()
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return ctx.Err()
		case <-timer.C:
		}
	}
	return ctx.Err()
}

func (g *RateGate) Observe(attempt model.RequestAttempt, retryAfter time.Duration) {
	if attempt.HTTPStatus == nil {
		return
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if *attempt.HTTPStatus == http.StatusTooManyRequests {
		g.interval += min(g.interval, time.Duration(math.MaxInt64)-g.interval)
	}
	if retryAfter > 0 {
		// 后续 Worker 也要遵守上游要求的暂停时间。
		until := time.Now().Add(retryAfter)
		if until.After(g.blockedUntil) {
			g.blockedUntil = until
		}
	}
}
