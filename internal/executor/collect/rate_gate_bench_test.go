package collect

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

// drain 用 workers 个 goroutine 在 window 内持续取令牌，返回实际发出速率（次/秒）。
func drain(g *RateGate, workers int, window time.Duration) float64 {
	ctx, cancel := context.WithTimeout(context.Background(), window)
	defer cancel()
	var issued atomic.Int64
	var group sync.WaitGroup
	start := time.Now()
	for range workers {
		group.Go(func() {
			for ctx.Err() == nil {
				if err := g.Wait(ctx); err != nil {
					return
				}
				issued.Add(1)
			}
		})
	}
	group.Wait()
	return float64(issued.Load()) / time.Since(start).Seconds()
}

func throttleAttempt() scratch.RequestAttempt {
	status := int16(http.StatusTooManyRequests)
	return scratch.RequestAttempt{HTTPStatus: &status, RequestedAt: time.Now()}
}

// G1/G2 速率精度与不超发：实际速率落在 [0.80, 1.02] × 目标区间。
func TestRateGateAccuracy(t *testing.T) {
	if testing.Short() {
		t.Skip("timing sensitive")
	}
	for _, target := range []float64{50, 200, 500} {
		gate, err := NewRateGate(target)
		if err != nil {
			t.Fatal(err)
		}
		const window = 400 * time.Millisecond
		got := drain(gate, 8, window)
		ratio := got / target
		if ratio < 0.80 || ratio > 1.02 {
			t.Errorf("target %.0f: achieved %.1f (%.1f%%)", target, got, 100*ratio)
		}
		if got > target*1.02 {
			t.Errorf("target %.0f: overshot to %.1f", target, got)
		}
	}
}

// G3 公平性：100 个并发等待不应出现饥饿，最后一个的等待不超过一轮队列长度。
func TestRateGateFairness(t *testing.T) {
	if testing.Short() {
		t.Skip("timing sensitive")
	}
	const (
		target  = 200.0
		waiters = 100
	)
	gate, err := NewRateGate(target)
	if err != nil {
		t.Fatal(err)
	}
	var gateGroup sync.WaitGroup
	gateGroup.Add(waiters)
	var slowest atomic.Int64
	begin := time.Now()
	for range waiters {
		gateGroup.Go(func() {
			defer gateGroup.Done()
			if err := gate.Wait(context.Background()); err != nil {
				return
			}
			wait := int64(time.Since(begin))
			for {
				old := slowest.Load()
				if wait <= old || slowest.CompareAndSwap(old, wait) {
					return
				}
			}
		})
	}
	gateGroup.Wait()
	limit := time.Duration(float64(waiters) / target * float64(time.Second) * 1.5)
	if max := time.Duration(slowest.Load()); max > limit {
		t.Fatalf("slowest waiter %s exceeded %s", max, limit)
	}
}

// G4 取消：等待中的请求返回 context.Canceled，不占用后续令牌。
func TestRateGateCancel(t *testing.T) {
	gate, err := NewRateGate(1)
	if err != nil {
		t.Fatal(err)
	}
	if err = gate.Wait(t.Context()); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if err = gate.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait during interval: %v", err)
	}
}

// G5 interval 边界：非法速率报错，极端速率不 panic 且间隔不小于 1ns。
func TestRateGateIntervalBounds(t *testing.T) {
	for _, bad := range []float64{0, -1, math.NaN(), math.Inf(1), math.Inf(-1), 1e-12} {
		if _, err := NewRateGate(bad); err == nil {
			t.Errorf("rate %v accepted", bad)
		}
	}
	fast, err := NewRateGate(1e9)
	if err != nil {
		t.Fatalf("high rate rejected: %v", err)
	}
	if fast.interval < time.Nanosecond {
		t.Fatalf("interval %s below 1ns", fast.interval)
	}
}

// G6 同波 429 只降速一次：同一批在途响应的重复 429 不再翻倍。
func TestRateGateThrottleOncePerWave(t *testing.T) {
	gate, err := NewRateGate(1000)
	if err != nil {
		t.Fatal(err)
	}
	before := gate.interval
	first := gate.Observe(throttleAttempt(), 0)
	if first == nil {
		t.Fatal("first 429 did not throttle")
	}
	if gate.interval != 2*before || first.NewRPS != 500 {
		t.Fatalf("interval %s newRPS %v, want %s and 500", gate.interval, first.NewRPS, 2*before)
	}
	if again := gate.Observe(throttleAttempt(), 0); again != nil || gate.interval != 2*before {
		t.Fatalf("same-wave 429 throttled again: %v", gate.interval)
	}
	// 超过当前间隔后的 429 才允许再次翻倍。
	time.Sleep(2*before + 5*time.Millisecond)
	if next := gate.Observe(throttleAttempt(), 0); next == nil || gate.interval != 4*before {
		t.Fatalf("later 429 did not halve rate: %s", gate.interval)
	}
}

// G7 降速有上限：到达 10 秒间隔后不再继续降速。
func TestRateGateThrottleCeiling(t *testing.T) {
	gate, err := NewRateGate(100)
	if err != nil {
		t.Fatal(err)
	}
	gate.interval = maxThrottleInterval
	if event := gate.Observe(throttleAttempt(), 0); event != nil {
		t.Fatalf("throttled past ceiling: %+v", event)
	}
	if gate.interval != maxThrottleInterval {
		t.Fatalf("interval %s moved past ceiling", gate.interval)
	}
}

// G8 Retry-After：短等待阻塞所有线程，超长等待直接返回可暂停错误。
func TestRateGateRetryAfterBounds(t *testing.T) {
	gate, err := NewRateGate(100)
	if err != nil {
		t.Fatal(err)
	}
	gate.Observe(throttleAttempt(), 3*time.Second)
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Millisecond)
	defer cancel()
	if err = gate.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("wait during retry-after: %v", err)
	}

	long, err := NewRateGate(100)
	if err != nil {
		t.Fatal(err)
	}
	long.Observe(throttleAttempt(), 11*time.Minute)
	var pause *scratch.RetryAfterError
	if err = long.Wait(t.Context()); !errors.As(err, &pause) {
		t.Fatalf("long retry-after: %v", err)
	}
}

// G9 高速率稳定性：1 秒内不衰减、不超发。
func TestRateGateHighRate(t *testing.T) {
	if testing.Short() {
		t.Skip("timing sensitive")
	}
	gate, err := NewRateGate(500)
	if err != nil {
		t.Fatal(err)
	}
	got := drain(gate, 16, time.Second)
	if ratio := got / 500; ratio < 0.80 || ratio > 1.02 {
		t.Fatalf("500 rps achieved %.1f (%.1f%%)", got, 100*ratio)
	}
}

// BenchmarkRateGate 串行取令牌，用于观察单次放行的调度成本。
func BenchmarkRateGate(b *testing.B) {
	for _, target := range []float64{100, 500, 2000} {
		b.Run(fmt.Sprintf("rps=%.0f", target), func(b *testing.B) {
			gate, err := NewRateGate(target)
			if err != nil {
				b.Fatal(err)
			}
			ctx := context.Background()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if err = gate.Wait(ctx); err != nil {
					b.Fatal(err)
				}
			}
			b.StopTimer()
			b.ReportMetric(float64(b.N)/b.Elapsed().Seconds(), "req/s")
		})
	}
}
