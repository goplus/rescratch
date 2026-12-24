// Package executor 管理一次派发的受理、进度和终态，具体采集工作由处理器完成。
package executor

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"math"
	"slices"
	"sync"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

var (
	ErrInvalidDispatch  = errors.New("invalid executor dispatch")
	ErrDispatchConflict = errors.New("dispatch identity conflicts with an existing run")
	ErrHandlerMissing   = errors.New("executor handler is not registered for this type")
	ErrDispatchExpired  = errors.New("dispatch deadline or lease has expired")
	ErrReconcile        = errors.New("unfinished dispatch requires reconciliation")
	ErrStaleRun         = errors.New("stale executor run or invalid transition")
	ErrInvalidResult    = errors.New("invalid executor result or regressing progress")
	ErrStoreUnavailable = errors.New("executor store unavailable")
)

// RunState 只描述本次派发，任务是否重试由调度器决定。
type RunState string

const (
	RunAccepted  RunState = "accepted"
	RunRunning   RunState = "running"
	RunSucceeded RunState = "succeeded"
	RunFailed    RunState = "failed"
	RunCancelled RunState = "cancelled"
)

func (s RunState) terminal() bool {
	return s == RunSucceeded || s == RunFailed || s == RunCancelled
}

// Run 保存不可变的派发身份和最近一次成功写入的进度。内部校验信息不对外返回。
type Run struct {
	DispatchID        string          `json:"dispatch_id"`          // 同一次网络重投沿用
	TaskID            string          `json:"task_id"`              // 调度任务编号
	AttemptID         string          `json:"attempt_id"`           // 执行尝试编号
	TaskType          api.TaskType    `json:"task_type"`            // 对应注册的处理器
	LeaseID           string          `json:"lease_id"`             // 本次派发的租约
	PayloadDigest     [32]byte        `json:"-"`                    // 识别相同编号下的参数变更
	Deadline          *time.Time      `json:"-"`                    // 原任务的截止时间
	LeaseExpiresAt    *time.Time      `json:"-"`                    // 原派发的租约到期时间
	State             RunState        `json:"state"`                // 当前执行状态
	Sequence          int64           `json:"sequence"`             // 每次成功写入后递增
	Checkpoint        json.RawMessage `json:"checkpoint,omitempty"` // 可用于恢复的最近断点
	CheckpointVersion int64           `json:"checkpoint_version"`   // 无断点时为零
	Result            Result          `json:"result"`               // 最近阶段或终态的执行事实
	ErrorCode         string          `json:"error_code,omitempty"` // 稳定的失败或取消原因
	Error             string          `json:"error,omitempty"`      // 固定的脱敏说明
	CreatedAt         time.Time       `json:"created_at"`           // 首次受理时间
	UpdatedAt         time.Time       `json:"updated_at"`           // 最近写入时间
}

// Result 只记录执行事实，实际收益由提交方计算。业务方须对事实和引用脱敏。
type Result struct {
	Facts             json.RawMessage    `json:"facts,omitempty"`              // 阶段或最终结果摘要
	ResultRef         string             `json:"result_ref,omitempty"`         // 逐项结果引用
	ActualUsage       api.ResourceVector `json:"actual_usage,omitempty"`       // 本次派发的累计用量
	ActualDurationMS  *int64             `json:"actual_duration_ms,omitempty"` // 累计执行毫秒数，未提供时自动计时
	Checkpoint        json.RawMessage    `json:"checkpoint,omitempty"`         // 本次提交的断点，省略时沿用已有断点
	CheckpointVersion int64              `json:"checkpoint_version,omitempty"` // 提交断点时必须为正
}

// Progress 仅在本次执行期间有效。每完成一个可恢复阶段，处理器应检查 Save 的返回值。
type Progress struct {
	Previous Result             // 恢复时已保存的阶段事实和累计读数
	Save     func(Result) error // 同步提交进度，成功后才可依赖该断点
}

// Handler 按任务类型执行一次操作。派发参数中的断点来自已保存的执行记录。
type Handler interface {
	Type() api.TaskType
	Execute(context.Context, api.Dispatch, Progress) (Result, error)
}

// Runtime 的处理器表在执行期间只读。
type Runtime struct {
	Store    Store                    // 执行记录存储
	Handlers map[api.TaskType]Handler // 任务类型与处理器的对应关系
	Now      func() time.Time         // 测试时可注入时钟
}

func (r *Runtime) now() time.Time {
	if r.Now != nil {
		return r.Now()
	}
	return time.Now()
}

// Execute 只在首次受理时启动处理器。已保存的业务失败与成功一样返回原记录和 nil。
func (r *Runtime) Execute(ctx context.Context, d api.Dispatch) (Run, error) {
	return r.execute(ctx, d, nil)
}

// Resume 仅供对账方在确认原执行已停止后调用。序号来自核对时的快照，不能用租约过期代替停机确认。
func (r *Runtime) Resume(ctx context.Context, d api.Dispatch, expectedSequence int64) (Run, error) {
	return r.execute(ctx, d, &expectedSequence)
}

func (r *Runtime) execute(ctx context.Context, d api.Dispatch, resume *int64) (Run, error) {
	if r == nil || r.Store == nil {
		return Run{}, ErrStoreUnavailable
	}
	if err := validateDispatch(d); err != nil {
		return Run{}, err
	}
	run, found, err := r.Store.Get(ctx, d.DispatchID)
	if err != nil {
		return Run{}, err
	}
	if found {
		if !run.matches(d) {
			return Run{}, ErrDispatchConflict
		}
		if run.State.terminal() {
			return run, nil
		}
		if resume == nil {
			return run, ErrReconcile
		}
	}
	if resume != nil && (!found || run.Sequence != *resume) {
		return run, ErrStaleRun
	}
	kind := api.TaskType(d.TaskType)
	handler := r.Handlers[kind]
	if handler == nil || handler.Type() != kind {
		return run, ErrHandlerMissing
	}
	if err := ctx.Err(); err != nil {
		return run, err
	}
	now := r.now()
	if expired(now, d.Deadline, d.LeaseExpiresAt) {
		return run, ErrDispatchExpired
	}
	if !found {
		run, found, err = r.Store.Begin(ctx, d, now)
		if err != nil {
			return run, err
		}
		// Get 和 Begin 之间可能已有另一个请求受理了同一派发。
		if found {
			if !run.State.terminal() {
				return run, ErrReconcile
			}
			return run, nil
		}
	}
	run.State = RunRunning
	run.UpdatedAt = now
	run.Sequence++
	if err := r.Store.Update(ctx, run, run.Sequence-1); err != nil {
		return run, err
	}
	// 处理器可以修改自己的输入，调用方仍可使用原派发重投。
	d.Payload = bytes.Clone(d.Payload)
	d.ResourcePoolIDs = slices.Clone(d.ResourcePoolIDs)
	d.EffectiveUsage = maps.Clone(d.EffectiveUsage)
	d.ReservedUsage = maps.Clone(d.ReservedUsage)
	d.Deadline = copyPtr(run.Deadline)
	d.LeaseExpiresAt = copyPtr(run.LeaseExpiresAt)
	d.Checkpoint = bytes.Clone(run.Checkpoint)
	d.CheckpointVersion = run.CheckpointVersion
	return r.invoke(ctx, d, handler, run)
}

func expired(now time.Time, limits ...*time.Time) bool {
	for _, limit := range limits {
		if limit != nil && !now.Before(*limit) {
			return true
		}
	}
	return false
}

// invoke 将进度提交和终态写入串行化，防止迟到的回调覆盖终态。
func (r *Runtime) invoke(ctx context.Context, d api.Dispatch, handler Handler, run Run) (Run, error) {
	start := r.now()
	previousDuration := run.Result.ActualDurationMS
	limit := run.LeaseExpiresAt
	if run.Deadline != nil && (limit == nil || run.Deadline.Before(*limit)) {
		limit = run.Deadline
	}
	if limit != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, limit.Sub(start))
		defer cancel()
	}
	var mu sync.Mutex
	var saveErr error
	closed := false
	progress := Progress{Previous: run.Result.clone()}
	progress.Previous.Checkpoint = bytes.Clone(run.Checkpoint)
	progress.Previous.CheckpointVersion = run.CheckpointVersion
	progress.Save = func(result Result) error {
		mu.Lock()
		defer mu.Unlock()
		if closed {
			return ErrStaleRun
		}
		if saveErr != nil {
			return saveErr
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		now := r.now()
		if expired(now, limit) {
			return ErrDispatchExpired
		}
		next, err := run.advance(result, now)
		if err != nil {
			return err
		}
		if saveErr = r.Store.Update(ctx, next, run.Sequence); saveErr != nil {
			if ctx.Err() != nil && errors.Is(saveErr, ctx.Err()) {
				saveErr = nil
				return ctx.Err()
			}
			return saveErr
		}
		run = next
		return nil
	}

	var result Result
	var handlerErr error
	func() {
		// 处理器异常退出时也要关闭提交入口，保留已写入的进度供对账。
		defer func() {
			mu.Lock()
			closed = true
			mu.Unlock()
		}()
		if ctx.Err() == nil {
			result, handlerErr = handler.Execute(ctx, d, progress)
		}
	}()
	if saveErr != nil {
		// 写入结果可能未知，先对账，不能用之后的终态覆盖它。
		return run, saveErr
	}
	now := r.now()
	next, invalid := run.advance(result, now)
	if invalid != nil {
		// 错误结果不能覆盖已确认的进度，也不能作为成功结果重放。
		next = run
		next.Sequence++
		next.UpdatedAt = now
	}
	if result.ActualDurationMS == nil || invalid != nil {
		elapsed := max(now.Sub(start).Milliseconds(), 0)
		if previousDuration != nil {
			elapsed = min(elapsed, math.MaxInt64-*previousDuration) + *previousDuration
		}
		if prior := run.Result.ActualDurationMS; prior != nil {
			elapsed = max(elapsed, *prior)
		}
		next.Result.ActualDurationMS = &elapsed
	}
	switch {
	case ctx.Err() != nil || expired(now, limit) || errors.Is(handlerErr, context.Canceled) || errors.Is(handlerErr, context.DeadlineExceeded):
		next.State, next.ErrorCode, next.Error = RunCancelled, "CANCELLED", "execution cancelled or timed out"
	case invalid != nil || errors.Is(handlerErr, ErrInvalidResult):
		next.State, next.ErrorCode, next.Error = RunFailed, "INVALID_RESULT", "invalid execution result"
	case handlerErr != nil:
		next.State, next.ErrorCode, next.Error = RunFailed, "HANDLER_FAILED", "task execution failed"
	default:
		next.State = RunSucceeded
	}
	// 即使调用方已取消，也给存储层一次有时间上限的终态写入机会。
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return next, r.Store.Update(saveCtx, next, run.Sequence)
}
