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

// Failure 只携带允许对外公开的分类，底层异常不进入持久化报告。
type Failure struct {
	Code    string     // 处理器确定的稳定错误码
	RetryAt *time.Time // 空值表示不应自动重试
}

func (e *Failure) Error() string { return e.Code }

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
	SessionID         string          `json:"session_id,omitempty"` // 最初派发时的执行器会话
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
	RetryAt           *time.Time      `json:"retry_at,omitempty"`   // 可重试错误的最早重试时间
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
	DispatchID string             // 当前派发编号，用于关联本次采集记录与逐项结果
	TaskID     string             // 调度任务编号，读取结果时由发现侧核对
	Previous   Result             // 恢复时已保存的阶段事实和累计读数
	Save       func(Result) error // 同步提交进度，成功后才可依赖该断点
}

// Handler 按任务类型执行一次操作。派发参数中的断点来自已保存的执行记录。
type Handler interface {
	Type() api.TaskType
	Execute(context.Context, api.Dispatch, Progress) (Result, error)
}

// Runtime 的处理器表在执行期间只读。
type Runtime struct {
	Store            Store                    // 执行记录存储
	ProgressInterval time.Duration            // 持有节点锁时周期回报，零值沿用固定租约
	PauseOnShutdown  bool                     // 常驻服务停止时保留断点，由持有节点锁的新进程恢复
	Handlers         map[api.TaskType]Handler // 任务类型与处理器的对应关系
	Now              func() time.Time         // 测试时可注入时钟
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

// Start 在调用方管理的执行上下文中领取已受理的任务。领取时仍须核对序号。
type Start func(context.Context) (Run, error)

// Accept 只负责受理。首次成功写入后返回启动函数，重投只返回已有记录。
// 网络请求可以在此时结束，任务执行、租约和进程退出各自有独立的生命周期。
func (r *Runtime) Accept(ctx context.Context, d api.Dispatch) (Run, Start, error) {
	run, start, err := r.prepare(ctx, d, nil)
	if errors.Is(err, ErrReconcile) {
		return run, nil, nil
	}
	return run, start, err
}

func (r *Runtime) execute(ctx context.Context, d api.Dispatch, resume *int64) (Run, error) {
	run, start, err := r.prepare(ctx, d, resume)
	if err != nil || start == nil {
		return run, err
	}
	return start(ctx)
}

func (r *Runtime) prepare(ctx context.Context, d api.Dispatch, resume *int64) (Run, Start, error) {
	if r == nil || r.Store == nil {
		return Run{}, nil, ErrStoreUnavailable
	}
	if err := validateDispatch(d); err != nil {
		return Run{}, nil, err
	}
	run, found, err := r.Store.Get(ctx, d.DispatchID)
	if err != nil {
		return Run{}, nil, err
	}
	if found {
		if !run.matches(d) {
			return Run{}, nil, ErrDispatchConflict
		}
		if run.State.terminal() {
			return run, nil, nil
		}
		if resume == nil {
			return run, nil, ErrReconcile
		}
	}
	if resume != nil && (!found || run.Sequence != *resume) {
		return run, nil, ErrStaleRun
	}
	kind := api.TaskType(d.TaskType)
	handler := r.Handlers[kind]
	if handler == nil || handler.Type() != kind {
		return run, nil, ErrHandlerMissing
	}
	if err := ctx.Err(); err != nil {
		return run, nil, err
	}
	now := r.now()
	if expired(now, d.Deadline, d.LeaseExpiresAt) {
		return run, nil, ErrDispatchExpired
	}
	if !found {
		run, found, err = r.Store.Begin(ctx, d, now)
		if err != nil {
			return run, nil, err
		}
		// Get 和 Begin 之间可能已有另一个请求受理了同一派发。
		if found {
			if !run.State.terminal() {
				return run, nil, ErrReconcile
			}
			return run, nil, nil
		}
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
	// 派发应答与后台执行各持一份快照。即使启动函数重复调用，也只有一次能领取成功。
	snapshot := run.clone()
	return run, func(ctx context.Context) (Run, error) {
		run := snapshot
		run.State = RunRunning
		run.UpdatedAt = r.now()
		run.Sequence++
		if err := r.Store.Update(ctx, run, run.Sequence-1); err != nil {
			return run, err
		}
		return r.invoke(ctx, d, handler, run)
	}, nil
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
	parent := ctx
	start := r.now()
	previousDuration := run.Result.ActualDurationMS
	limit := run.LeaseExpiresAt
	// 常驻模式下，初始租约限制受理和重启恢复。运行中由节点锁保证单实例，
	// Core 按累计报告续租，失联时先对账，不能仅凭租约到期重复派发。
	if r.ProgressInterval > 0 {
		limit, d.LeaseExpiresAt = nil, nil
	}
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
	progress := Progress{DispatchID: run.DispatchID, TaskID: run.TaskID, Previous: run.Result.clone()}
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

	if r.ProgressInterval > 0 {
		// 下载大文件期间可能没有业务断点，定期提交原累计读数并递增报告序号。
		pulse, stop := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			tick := time.NewTicker(r.ProgressInterval)
			defer tick.Stop()
			for {
				select {
				case <-pulse.Done():
					return
				case <-tick.C:
					if progress.Save(Result{}) != nil {
						return
					}
				}
			}
		}()
		defer func() { stop(); <-done }()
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
	if r.PauseOnShutdown && parent.Err() != nil {
		return run, ErrReconcile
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
		var failure *Failure
		if errors.As(handlerErr, &failure) && failure.Code != "" {
			next.ErrorCode, next.RetryAt = failure.Code, copyPtr(failure.RetryAt)
		}
	default:
		next.State = RunSucceeded
	}
	// 即使调用方已取消，也给存储层一次有时间上限的终态写入机会。
	saveCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	return next, r.Store.Update(saveCtx, next, run.Sequence)
}
