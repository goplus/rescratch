package main

import (
	"context"
	"log/slog"
	"sync"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	eh "github.com/goplus/rescratch/internal/executor/http"
	pg "github.com/goplus/rescratch/internal/scheduler/postgres"
)

// 每个统计窗口只保留聚合结果，避免逐张打印派发日志。
type sample struct {
	Count   int64
	TotalUS int64
	MaxUS   int64
}

type counters struct {
	mu     sync.Mutex
	stages map[string]sample
	stops  map[string]int
}

func (c *counters) observe(stage string, start time.Time) {
	us := time.Since(start).Microseconds()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.addLocked(stage, 1, us, us)
}

// 成功批次与任务数共用同一时间样本，空转与失败只计入 reserve。
func (c *counters) reserved(n int, start time.Time) {
	us := time.Since(start).Microseconds()
	c.mu.Lock()
	defer c.mu.Unlock()
	c.addLocked("reserve_batch", 1, us, us)
	c.addLocked("reserve_task", int64(n), us, us/int64(n))
}

func (c *counters) addLocked(stage string, count, us, peak int64) {
	if c.stages == nil {
		c.stages = map[string]sample{}
	}
	s := c.stages[stage]
	s.Count += count
	s.TotalUS += us
	s.MaxUS = max(s.MaxUS, peak)
	c.stages[stage] = s
}

func (c *counters) stop(reason string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.stops == nil {
		c.stops = map[string]int{}
	}
	c.stops[reason]++
}

// 交换整张表，日志输出期间不阻塞新样本写入。
func (c *counters) drain() (map[string]sample, map[string]int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	stages, stops := c.stages, c.stops
	c.stages, c.stops = nil, nil
	return stages, stops
}

func (l *loops) log(ctx context.Context) error {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	start := time.Now()
	for {
		select {
		case <-ctx.Done():
			return nil
		case now := <-ticker.C:
			stages, stops := l.stats.drain()
			_, _, total := l.snapshot()
			slog.Info("调度统计", "stages", stages, "stops", stops, "in_flight", total, "dispatch_per_sec", float64(stages["dispatch_http"].Count)/now.Sub(start).Seconds())
			start = now
		}
	}
}

type timedStore struct {
	*pg.Core
	stats *counters
}

func (s timedStore) Record(ctx context.Context, id string, status api.Disposition) (api.Disposition, error) {
	defer s.stats.observe("record", time.Now())
	return s.Core.Record(ctx, id, status)
}

type timedRouter struct {
	eh.Router
	stats *counters
}

func (r timedRouter) Dispatch(ctx context.Context, t api.Target, d api.Dispatch) (api.Disposition, error) {
	defer r.stats.observe("dispatch_http", time.Now())
	return r.Router.Dispatch(ctx, t, d)
}
