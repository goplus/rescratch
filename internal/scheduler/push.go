package scheduler

import (
	"context"
	"sync"

	api "github.com/goplus/rescratch/api/scheduler"
)

// PushIdempotency 保存请求级 Push 响应。仅作为 Core 热路径的短期缓存，最终状态以数据库为准。
type PushIdempotency struct {
	mu     sync.Mutex
	values map[string]pushRecord
}

type pushRecord struct {
	digest string
	value  api.PushResponse
}

func NewPushIdempotency() *PushIdempotency {
	return &PushIdempotency{values: make(map[string]pushRecord)}
}

// PushHandler 只抽象批量结算边界，具体数据库事务由 Core 实现。
type PushHandler interface {
	Push(context.Context, api.PullIdentity, string, api.PushRequest) (api.PushResponse, error)
}
