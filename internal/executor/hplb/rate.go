package hplb

import (
	"context"
	"math"
	"sync"
	"time"
)

type bucket struct {
	rate   float64
	burst  float64
	tokens float64
	last   time.Time
}

func newBucket(rate, burst int64) *bucket {
	if rate <= 0 {
		return nil
	}
	if burst <= 0 {
		burst = defaultBurst(rate)
	}
	now := time.Now()
	return &bucket{rate: float64(rate), burst: float64(burst), tokens: float64(burst), last: now}
}

func (b *bucket) refill(now time.Time) {
	if b == nil || b.rate <= 0 {
		return
	}
	if b.last.IsZero() {
		b.last = now
		b.tokens = b.burst
		return
	}
	delta := now.Sub(b.last).Seconds()
	if delta > 0 {
		b.tokens = math.Min(b.burst, b.tokens+delta*b.rate)
		b.last = now
	}
}

func (b *bucket) delay(n int64) time.Duration {
	if b == nil || b.rate <= 0 || b.tokens >= float64(n) {
		return 0
	}
	seconds := (float64(n) - b.tokens) / b.rate
	if seconds <= 0 {
		return time.Nanosecond
	}
	delay := time.Duration(seconds * float64(time.Second))
	if delay <= 0 {
		return time.Nanosecond
	}
	return delay
}

func (b *bucket) consume(n int64) { b.tokens -= float64(n) }

type rateGroup struct {
	mu      sync.Mutex
	global  *bucket
	classes map[Class]*bucket
}

func newRateGroup(cfg Config) *rateGroup {
	classes := make(map[Class]*bucket, len(cfg.Classes))
	for class, classCfg := range cfg.Classes {
		classes[class] = newBucket(classCfg.RateBPS, classCfg.BurstBytes)
	}
	return &rateGroup{global: newBucket(cfg.GlobalRateBPS, cfg.GlobalBurstBytes), classes: classes}
}

func (g *rateGroup) wait(ctx context.Context, class Class, request *bucket, n int64) error {
	if n <= 0 {
		return nil
	}
	for {
		g.mu.Lock()
		now := time.Now()
		buckets := []*bucket{g.global, g.classes[class], request}
		wait := time.Duration(0)
		for _, bucket := range buckets {
			if bucket == nil {
				continue
			}
			bucket.refill(now)
			if delay := bucket.delay(n); delay > wait {
				wait = delay
			}
		}
		if wait == 0 {
			for _, bucket := range buckets {
				if bucket != nil {
					bucket.consume(n)
				}
			}
			g.mu.Unlock()
			return nil
		}
		g.mu.Unlock()
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			if !timer.Stop() {
				<-timer.C
			}
			return ctx.Err()
		case <-timer.C:
		}
	}
}
