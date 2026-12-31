package schedulerapi

import (
	"context"
	"errors"
	"strings"
	"time"
)

// Site 绑定已获授权的提交方。订阅只返回该提交方的任务事件。
type Site interface {
	SubmitTask(context.Context, TaskSpec) (TaskRef, error)
	GetTask(context.Context, string) (TaskSnapshot, error)
	WatchEvents(context.Context, EventCursor) (EventPage, error)
}

// BatchSite 是 Discovery 使用的批量任务与结果交接接口。
// 单项 Site 保留给兼容调用方，新的 Discovery 链路应优先使用此接口。
type BatchSite interface {
	BatchSubmit(context.Context, BatchSubmitRequest) (BatchSubmitResponse, error)
	PullResults(context.Context, ResultsPullRequest) (ResultsPullResponse, error)
	AckResults(context.Context, ResultsAckRequest) (ResultsAckResponse, error)
}

// ConfiguredSite 提供提交和估算所需的只读信息，不暴露调度参数。
type ConfiguredSite interface {
	Site
	GetUsageDefaults(context.Context, string) (UsageDefaults, error)
}

// UsageDefaults 表示一个基准任务的默认用量，配置变更不改写已提交的估计。
type UsageDefaults struct {
	Version     string         `json:"version"`
	BaseObjects int64          `json:"base_objects"`
	Usage       ResourceVector `json:"usage"`
}

type EventCursor struct {
	SubscriptionID string `json:"subscription_id"`  // 已授权的事件流
	Cursor         string `json:"cursor,omitempty"` // 上一页的 next_cursor，首次留空
	Limit          int    `json:"limit,omitempty"`  // 默认 100，最多 1000
}

type EventPage struct {
	Events     []Event `json:"events"`      // 依提交顺序排列
	NextCursor string  `json:"next_cursor"` // 不透明续读位置，空页保持原值
}

type QueueFullError struct {
	Code      string    `json:"code"`      // QUEUE_FULL
	Group     string    `json:"group"`     // 只暂停该组
	Retryable bool      `json:"retryable"` // 可以用原键重试
	RetryAt   time.Time `json:"retry_at"`  // UTC 最早重试时刻
}

func (e *QueueFullError) Error() string { return "scheduler queue full" }

// PermanentRejectError 表示请求已确认不会被 Scheduler 受理；调用方不得重提原单。
type PermanentRejectError struct {
	Code  string
	Cause error
}

func (e *PermanentRejectError) Unwrap() error { return e.Cause }

func (e *PermanentRejectError) Error() string {
	if e.Cause == nil {
		return "scheduler permanently rejected task: " + e.Code
	}
	return "scheduler permanently rejected task: " + e.Code + ": " + e.Cause.Error()
}

type ExecutorRegistration struct {
	ExecutorID      string   `json:"executor_id"`       // 稳定节点 ID
	Name            string   `json:"name"`              // 显示名称
	Endpoint        string   `json:"endpoint"`          // 经授权的适配器地址
	TaskTypes       []string `json:"task_types"`        // 支持的完整任务类型
	ResourcePoolIDs []string `json:"resource_pool_ids"` // 可用共享池
	MaxConcurrency  int32    `json:"max_concurrency"`   // 接单上限，零暂停接单
}

type Target struct {
	ExecutorID string `json:"executor_id"` // 派发时的节点
	SessionID  string `json:"session_id"`  // 派发时的会话，查询时保持不变
	Endpoint   string `json:"endpoint"`    // 派发时的适配器地址
}

// EndpointKey 兼容旧命令行保存的根路径尾斜杠，不改变协议、端口或节点身份。
func EndpointKey(endpoint string) string { return strings.TrimSuffix(endpoint, "/") }

// ErrRecoveryDeferred 表示原节点暂不可核实。保留原预留，下一轮再对账。
var ErrRecoveryDeferred = errors.New("executor recovery deferred")

type Disposition string

const (
	Accepted Disposition = "accepted" // 已受理，后续等执行报告
	Rejected Disposition = "rejected" // 确认未受理且此 ID 不会再生效
	Unknown  Disposition = "unknown"  // 结果未知，包括暂时查不到记录
)

// ExecutorAdapter 对同一 dispatch_id 幂等。Inspect 不创建任务。
// 只有能保证迟到请求也不会生效时才能返回 Rejected。
type ExecutorAdapter interface {
	Dispatch(context.Context, Target, Dispatch) (Disposition, error)
	Inspect(context.Context, Target, string) (Disposition, error)
}

// RecoveryAdapter 通过原派发身份读取持久化的最终回执。仍在执行或无法确认时返回 nil。
// 只有确认旧执行已停止且无法再次生效时，才能返回允许重试的失败回执。
type RecoveryAdapter interface {
	ExecutorAdapter
	FinalReport(context.Context, Target, string) (*ExecutionReport, error)
}
