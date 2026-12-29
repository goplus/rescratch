package scheduler

import (
	"context"
	"errors"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// Delivery 将持久化的派发身份带回调用方，便于响应丢失后对账。
type Delivery struct {
	Target   api.Target      // 原节点和会话
	Dispatch api.Dispatch    // 派发内容
	State    api.Disposition // 受理结果
}

// Outbox 保证预留在外部调用前提交。记录结果失败时仍可按原 ID 查询。
type Outbox interface {
	Reserve(context.Context) (*Delivery, error)
	Lookup(context.Context, string) (*Delivery, error)
	Record(context.Context, string, api.Disposition) (api.Disposition, error)
}

type Dispatcher struct {
	Outbox  Outbox              // 事务存储
	Adapter api.ExecutorAdapter // 由调用方注入的传输实现
}

// DispatchNext 每次只领取一个任务。无候选时返回 nil, nil。
func (d Dispatcher) DispatchNext(ctx context.Context) (*Delivery, error) {
	if d.Outbox == nil || d.Adapter == nil {
		return nil, errors.New("missing dispatch dependency")
	}
	v, err := d.Outbox.Reserve(ctx)
	if err != nil || v == nil {
		// 提交结果未知时保留派发 ID，只允许对账。
		return v, err
	}
	return d.DispatchReserved(ctx, v)
}

// DispatchReserved 只发送已成功提交的预留。调用方必须保证同一派发只发送一次。
func (d Dispatcher) DispatchReserved(ctx context.Context, v *Delivery) (*Delivery, error) {
	if d.Outbox == nil || d.Adapter == nil || v == nil {
		return nil, errors.New("missing reserved dispatch dependency")
	}
	status, err := d.Adapter.Dispatch(ctx, v.Target, v.Dispatch)
	return d.record(ctx, v, status, err)
}

// Reconcile 只查询原派发，即使会话已更换也不重新下发。
func (d Dispatcher) Reconcile(ctx context.Context, id string) (*Delivery, error) {
	if d.Outbox == nil || d.Adapter == nil {
		return nil, errors.New("missing dispatch dependency")
	}
	v, err := d.Outbox.Lookup(ctx, id)
	if err != nil || v.State != api.Unknown {
		return v, err
	}
	status, err := d.Adapter.Inspect(ctx, v.Target, id)
	return d.record(ctx, v, status, err)
}

func (d Dispatcher) record(ctx context.Context, v *Delivery, status api.Disposition, callErr error) (*Delivery, error) {
	if callErr != nil || (status != api.Accepted && status != api.Rejected) {
		status = api.Unknown
	}
	// 网络调用超时后仍尝试写回 unknown。若写回也失败，created 仍然占位。
	save, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	state, err := d.Outbox.Record(save, v.Dispatch.DispatchID, status)
	if err != nil {
		return v, errors.Join(callErr, err)
	}
	v.State = state
	return v, callErr
}
