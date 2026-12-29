package executor

import (
	"context"
	"errors"
	"log/slog"
	"sync"

	api "github.com/goplus/rescratch/api/scheduler"
)

// ErrBusy 表示当前没有可用执行位或服务已停止接单。
var ErrBusy = errors.New("executor is busy")

// Workers 只限制本机同时执行的任务数。相同派发重投不再占用执行位。
type Workers struct {
	ctx      context.Context
	cancel   context.CancelFunc
	mu       sync.Mutex
	active   map[string]bool
	borrowed int
	limit    int
	stopped  chan struct{}
}

// NewWorkers 从服务上下文派生执行上下文，避免客户端断开时中断已受理的任务。
func NewWorkers(parent context.Context, limit int) *Workers {
	ctx, cancel := context.WithCancel(parent)
	return &Workers{ctx: ctx, cancel: cancel, limit: limit, active: make(map[string]bool), stopped: make(chan struct{})}
}

// Dispatch 先为新任务预占执行位。即使执行位用尽，原派发仍能查询和重放。
func (w *Workers) Dispatch(ctx context.Context, r *Runtime, d api.Dispatch) (Run, error) {
	if r == nil || r.Store == nil {
		return Run{}, ErrStoreUnavailable
	}
	if !w.claim(d.DispatchID) {
		if err := validateDispatch(d); err != nil {
			return Run{}, err
		}
		run, found, err := r.Store.Get(ctx, d.DispatchID)
		if err != nil {
			return Run{}, err
		}
		if !found {
			return Run{}, ErrBusy
		}
		if !run.matches(d) {
			return Run{}, ErrDispatchConflict
		}
		return run, nil
	}

	run, start, err := r.Accept(ctx, d)
	if err != nil || start == nil {
		w.release(d.DispatchID)
		return run, err
	}
	w.launch(run.DispatchID, start)
	return run, nil
}

// Active 用于节点心跳，包含受理入库中的派发。
func (w *Workers) Active() int {
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.active) + w.borrowed
}

func (w *Workers) claim(id string) bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.ctx.Err() != nil || w.active[id] || len(w.active)+w.borrowed >= w.limit {
		return false
	}
	w.active[id] = true
	return true
}

func (w *Workers) launch(id string, start Start) {
	go func() {
		defer w.release(id)
		// 处理器异常时保留最后一次成功写入的进度，不将未确认的结果上报为成功。
		defer func() {
			if recover() != nil {
				slog.Error("executor operation interrupted", "dispatch_id", id)
			}
		}()
		if _, err := start(context.WithValue(w.ctx, workersKey{}, w)); err != nil {
			slog.Error("executor dispatch requires reconciliation", "dispatch_id", id)
		}
	}()
}

func (w *Workers) release(id string) {
	w.mu.Lock()
	defer w.mu.Unlock()
	delete(w.active, id)
	if w.ctx.Err() != nil && len(w.active) == 0 {
		close(w.stopped)
	}
}

// Shutdown 等待已领取的操作停止，包含最后一次进度或终态写入。
func (w *Workers) Shutdown(ctx context.Context) error {
	w.mu.Lock()
	w.cancel()
	idle := len(w.active) == 0
	w.mu.Unlock()
	if idle {
		return nil
	}
	select {
	case <-w.stopped:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type workersKey struct{}

// BorrowWorker 临时占用一个空闲执行位。调用方必须在原派发结束前归还。
func BorrowWorker(ctx context.Context) (release func(), ok bool) {
	w, _ := ctx.Value(workersKey{}).(*Workers)
	if w == nil {
		return nil, false
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	if ctx.Err() != nil || len(w.active)+w.borrowed >= w.limit {
		return nil, false
	}
	w.borrowed++
	return func() { w.mu.Lock(); w.borrowed--; w.mu.Unlock() }, true
}
