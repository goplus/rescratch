// Package executor 定义执行器私有 HTTP 接口路径和错误响应。
package executor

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
