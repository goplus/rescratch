package collect

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// 汇总作品归档请求耗时，包含失败尝试。
type archiveTimingKey struct{}
type archiveTiming struct {
	mu     sync.Mutex
	stages map[string]archiveSample
}

type archiveSample struct {
	Count   int64
	TotalUS int64
	MaxUS   int64
}

func (a *archiveTiming) add(stage string, elapsed time.Duration) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.stages == nil {
		a.stages = make(map[string]archiveSample)
	}
	s := a.stages[stage]
	s.Count++
	us := elapsed.Microseconds()
	s.TotalUS += us
	s.MaxUS = max(s.MaxUS, us)
	a.stages[stage] = s
}

func archiveTimer(ctx context.Context, stage string) func() {
	a, _ := ctx.Value(archiveTimingKey{}).(*archiveTiming)
	if a == nil {
		return func() {}
	}
	start := time.Now()
	return sync.OnceFunc(func() { a.add(stage, time.Since(start)) })
}

// 每个 Worker 独立汇总，在窗口满十秒后的下一次任务结束时输出。
type archiveWindow struct {
	mu     sync.Mutex
	start  time.Time
	stages map[string]archiveSample
}

func (w *archiveWindow) record(start time.Time, task *archiveTiming, failed bool) {
	key := "success"
	if failed {
		key = "failure"
	}
	task.add(key, time.Since(start))
	task.mu.Lock()
	stages := task.stages
	task.stages = nil
	task.mu.Unlock()
	w.mu.Lock()
	if w.stages == nil {
		if w.start.IsZero() {
			w.start = start
		}
		w.stages = make(map[string]archiveSample)
	}
	for name, v := range stages {
		s := w.stages[name]
		s.Count += v.Count
		s.TotalUS += v.TotalUS
		s.MaxUS = max(s.MaxUS, v.MaxUS)
		w.stages[name] = s
	}
	elapsed := time.Since(w.start)
	if elapsed < 10*time.Second {
		w.mu.Unlock()
		return
	}
	out := w.stages
	w.stages = nil
	w.start = time.Now()
	w.mu.Unlock()
	slog.Info("作品归档耗时", "window_ms", elapsed.Milliseconds(), "stages", out)
}

func measure(ctx context.Context, key string) (context.Context, func()) {
	return ctx, archiveTimer(ctx, key)
}
