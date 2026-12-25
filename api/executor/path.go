// Package executor 定义执行器私有 HTTP 接口路径和错误响应。
package executor

import scheduler "github.com/goplus/rescratch/api/scheduler"

const (
	DispatchPath = "/internal/v1/executor/dispatch" // 提交派发，追加派发编号可查询执行状态
	ResultPath   = "/internal/v1/executor/results"  // 追加完整结果引用可查询终态结果
)

// ErrorResponse 与其他私有接口使用相同的错误格式。
type ErrorResponse struct {
	Code      string `json:"code"`      // 稳定错误码，供调用方分类处理
	Message   string `json:"message"`   // 脱敏说明，不包含底层存储错误
	RequestID string `json:"requestId"` // 对应本次响应的 X-Request-ID
}

const (
	FencePath     = "/internal/v1/executor/fence"           // 封存未受理编号，阻止迟到派发
	HeartbeatPath = "/internal/v1/executor/heartbeat"       // 调度器拉取节点状态，按进程代次注册
	ReportsPath   = "/internal/v1/executor/reports"         // 批量读取待确认的进度或终态报告
	ConfirmPath   = "/internal/v1/executor/reports/confirm" // 调度器结算后按序号确认
)

type Confirmation struct {
	Quarantine bool   `json:"quarantine,omitempty"` // 永久拒绝时隔离本序号，不标记为已结算
	DispatchID string `json:"dispatch_id"`          // 原派发编号
	Sequence   int64  `json:"sequence"`             // 已结算的报告序号
}

// FenceRequest 仅用于对账。受理和封存共用同一个不可重复的派发编号。
type FenceRequest struct {
	DispatchID string `json:"dispatch_id"` // 待查编号
	SessionID  string `json:"session_id"`  // 原派发会话
}

type FenceResult struct {
	FenceRequest
	Disposition scheduler.Disposition `json:"disposition"` // 已受理或确认不再受理
}

const (
	HistoryRunsPath              = "/internal/v1/executor/history/runs"
	HistoryCollectionResultsPath = "/internal/v1/executor/history/collection-results"
)
