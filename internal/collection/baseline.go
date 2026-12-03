package collection

import (
	"errors"
	"math"

	"slices"
	"sync"
	"time"

	"github.com/goplus/rescratch/model"
)

type HourlyBaseline map[model.EndpointKind][]int64

type latencySample struct {
	at          time.Time
	ms          int64
	unavailable bool
}
type BaselineGate struct {
	*RateGate
	mu                          sync.Mutex
	baseline                    HourlyBaseline
	samples                     map[model.EndpointKind][]latencySample
	initial                     time.Duration
	lastReduction, healthySince time.Time
}

func NewBaselineGate(rps float64, baseline HourlyBaseline) (*BaselineGate, error) {
	gate, err := NewRateGate(rps)
	if err != nil {
		return nil, err
	}
	for _, kind := range []model.EndpointKind{model.EndpointMetadata, model.EndpointProjectFile, model.EndpointAsset, model.EndpointAssetBackup, model.EndpointThumbnail} {
		hours := baseline[kind]
		if len(hours) != 24 || slices.ContainsFunc(hours, func(v int64) bool { return v <= 0 }) {
			return nil, errors.New("baseline requires 24 positive UTC hourly p95 values for " + string(kind))
		}
	}
	return &BaselineGate{RateGate: gate, baseline: baseline, samples: make(map[model.EndpointKind][]latencySample), initial: gate.interval}, nil
}

// 各接口分别计算最近五分钟的 p95，降速和暂停对整轮的 Worker 共同生效。
func (g *BaselineGate) Observe(a model.RequestAttempt, retry time.Duration) *model.ControlEvent {
	g.mu.Lock()
	defer g.mu.Unlock()
	event := g.RateGate.Observe(a, retry)
	now := time.Now().UTC()
	kind := a.EndpointKind
	samples := g.samples[kind]
	cutoff := now.Add(-5 * time.Minute)
	for len(samples) > 0 && samples[0].at.Before(cutoff) {
		samples = samples[1:]
	}
	bad := a.HTTPStatus == nil || *a.HTTPStatus >= 500
	g.samples[kind] = append(samples, latencySample{now, a.DurationMS, bad})
	g.RateGate.mu.Lock()
	defer g.RateGate.mu.Unlock()
	if event != nil {
		g.lastReduction = now
		g.healthySince = time.Time{}
		return event
	}
	if now.Before(g.blockedUntil) {
		return nil
	}
	worst := 0.0
	outage := false
	for k, window := range g.samples {
		var timings []int64
		failures := 0
		for _, s := range window {
			if s.at.Before(cutoff) {
				continue
			}
			timings = append(timings, s.ms)
			if s.unavailable {
				failures++
			}
		}
		if len(timings) == 0 {
			continue
		}
		slices.Sort(timings)
		p95 := timings[len(timings)-(len(timings)/20)-1]
		worst = max(worst, float64(p95)/float64(g.baseline[k][now.Hour()]))
		outage = outage || failures*100 > len(timings)
	}
	before := g.interval
	action := model.ControlActionThrottle
	reason := "BASELINE_LATENCY"
	var until *time.Time
	switch {
	case outage || worst > 3:
		if outage {
			reason = "UPSTREAM_FAILURE_RATE"
		}
		action = model.ControlActionPause
		g.blockedUntil = now.Add(10 * time.Minute)
		end := g.blockedUntil
		until = &end
		g.samples = make(map[model.EndpointKind][]latencySample)
	case worst > 2 && now.Sub(g.lastReduction) >= 5*time.Minute:
	case worst <= 1.2 && before > g.initial:
		if g.healthySince.IsZero() {
			g.healthySince = now
		}
		if now.Sub(g.healthySince) < 10*time.Minute {
			return nil
		}
		action = model.ControlActionResume
		reason = "BASELINE_RECOVERED"
	default:
		if worst > 1.2 {
			g.healthySince = time.Time{}
		}
		return nil
	}
	if action == model.ControlActionResume {
		g.interval = max(g.initial, time.Duration(float64(before)/1.1))
	} else {
		if before <= math.MaxInt64/2 {
			g.interval = before * 2
		}
		g.lastReduction = now
	}
	g.healthySince = time.Time{}
	close(g.changed)
	g.changed = make(chan struct{})
	e := &model.ControlEvent{Action: action, Reason: reason, At: now, PreviousRPS: float64(time.Second) / float64(before), NewRPS: float64(time.Second) / float64(g.interval)}
	e.ResumeAt = until
	return e
}
func (g *BaselineGate) RestoreRate(rps float64) error {
	restored, err := NewRateGate(rps)
	if err != nil {
		return err
	}
	g.interval = max(g.initial, restored.interval)
	return nil
}
