package executorhttp

import (
	"context"
	"errors"
	"log/slog"
	"time"

	scheduler "github.com/goplus/rescratch/api/scheduler"
)

var ErrEndpointNotConfigured = errors.New("executor endpoint is not configured")
var ErrIdentityMismatch = errors.New("executor identity mismatch")

// DispatchError 标识单次远端派发失败，不能掩盖 Dispatcher 合并返回的数据库错误。
type DispatchError struct{ error }

func (e *DispatchError) Unwrap() error { return e.error }

// Router 每轮只绑定心跳已验证的节点。旧任务仍使用原会话，不能拿新会话替换。
type Router struct {
	Clients  map[string]Client
	Verified map[string]string // 规范地址到本轮实测节点 ID
}

func (r Router) client(target scheduler.Target) (Client, error) {
	key := scheduler.EndpointKey(target.Endpoint)
	c, ok := r.Clients[key]
	if !ok || scheduler.EndpointKey(c.BaseURL) != key {
		return Client{}, ErrEndpointNotConfigured
	}
	if target.ExecutorID == "" || r.Verified[key] != target.ExecutorID {
		return Client{}, ErrIdentityMismatch
	}
	return c, nil
}

func (r Router) Dispatch(ctx context.Context, target scheduler.Target, d scheduler.Dispatch) (scheduler.Disposition, error) {
	c, err := r.client(target)
	if err != nil {
		return scheduler.Unknown, err
	}
	target.Endpoint = c.BaseURL
	call, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	status, err := c.Dispatch(call, target, d)
	if err != nil && ctx.Err() == nil {
		// 仍由 Dispatcher 持久化 unknown。仅当写回成功才允许下一轮继续。
		return scheduler.Unknown, &DispatchError{err}
	}
	return status, err
}

// 每轮每个节点至多等待一次失败请求。后续同节点的在途任务留待下轮核对。
// 仅在 HTTP 适配器边界转换错误，数据库和主权错误仍由 Core 处理。
func (r Router) deferRecovery(ctx context.Context, target scheduler.Target, id string, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	key := scheduler.EndpointKey(target.Endpoint)
	if r.Verified[key] == target.ExecutorID && target.ExecutorID != "" {
		delete(r.Verified, key)
		slog.Warn("原执行器暂不可用，保留预留", "executor_id", target.ExecutorID, "dispatch_id", id, "error", err)
	}
	return errors.Join(scheduler.ErrRecoveryDeferred, err)
}

func (r Router) Inspect(ctx context.Context, target scheduler.Target, id string) (scheduler.Disposition, error) {
	c, err := r.client(target)
	if err == nil {
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		target.Endpoint = c.BaseURL
		var status scheduler.Disposition
		status, err = c.Inspect(call, target, id)
		if err == nil {
			return status, nil
		}
	}
	return scheduler.Unknown, r.deferRecovery(ctx, target, id, err)
}

func (r Router) FinalReport(ctx context.Context, target scheduler.Target, id string) (*scheduler.ExecutionReport, error) {
	c, err := r.client(target)
	if err == nil {
		call, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		target.Endpoint = c.BaseURL
		var report *scheduler.ExecutionReport
		report, err = c.FinalReport(call, target, id)
		if err == nil {
			return report, nil
		}
	}
	return nil, r.deferRecovery(ctx, target, id, err)
}
