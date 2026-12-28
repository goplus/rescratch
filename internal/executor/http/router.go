package executorhttp

import (
	"context"
	"errors"

	scheduler "github.com/goplus/rescratch/api/scheduler"
)

var ErrEndpointNotConfigured = errors.New("executor endpoint is not configured")

// Router 根据派发时保存的节点地址把请求转给对应 Executor。
// 节点地址来自 Core 的 Target，不能从任务负载中推断。
type Router struct {
	Clients map[string]Client
}

func (r Router) client(target scheduler.Target) (Client, error) {
	c, ok := r.Clients[target.Endpoint]
	if !ok {
		return Client{}, ErrEndpointNotConfigured
	}
	return c, nil
}

func (r Router) Dispatch(ctx context.Context, target scheduler.Target, d scheduler.Dispatch) (scheduler.Disposition, error) {
	c, err := r.client(target)
	if err != nil {
		return scheduler.Unknown, err
	}
	return c.Dispatch(ctx, target, d)
}

func (r Router) Inspect(ctx context.Context, target scheduler.Target, id string) (scheduler.Disposition, error) {
	c, err := r.client(target)
	if err != nil {
		return scheduler.Unknown, err
	}
	return c.Inspect(ctx, target, id)
}

func (r Router) FinalReport(ctx context.Context, target scheduler.Target, id string) (*scheduler.ExecutionReport, error) {
	c, err := r.client(target)
	if err != nil {
		return nil, err
	}
	return c.FinalReport(ctx, target, id)
}
