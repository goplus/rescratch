package scheduler

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

var (
	ErrPullIdempotencyReuse = errors.New("pull idempotency key reused with different request")
	ErrReadyItemDuplicate   = errors.New("ready item already queued or in flight")
)

// ReadyItem 是调度器已经完成排序和预留的任务。Pull 只按入队顺序领取。
type ReadyItem struct {
	ItemID         string
	ProjectID      int64
	TaskType       string
	Payload        json.RawMessage
	LeaseID        string
	LeaseExpiresAt time.Time
}

type pullRecord struct {
	digest   string
	response api.PullResponse
	created  time.Time
}

// ReadyQueue 是 Core 的热路径队列。数据库仍是恢复依据，队列只保存当前已排好序的前缀。
type ReadyQueue struct {
	mu       sync.Mutex
	items    []ReadyItem
	inflight map[string]ReadyItem
	queued   map[string]struct{}
	idem     map[string]pullRecord
	notify   chan struct{}
}

func NewReadyQueue() *ReadyQueue {
	return &ReadyQueue{inflight: make(map[string]ReadyItem), queued: make(map[string]struct{}), idem: make(map[string]pullRecord), notify: make(chan struct{}, 1)}
}

func (q *ReadyQueue) Push(items ...ReadyItem) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for i, item := range items {
		if item.ItemID == "" || item.LeaseID == "" || item.LeaseExpiresAt.IsZero() || item.TaskType == "" || !json.Valid(item.Payload) {
			return errors.New("invalid ready item")
		}
		if _, ok := q.queued[item.ItemID]; ok {
			return ErrReadyItemDuplicate
		}
		for _, v := range q.items {
			if v.ItemID == item.ItemID {
				return ErrReadyItemDuplicate
			}
		}
		if _, ok := q.inflight[item.ItemID]; ok {
			return ErrReadyItemDuplicate
		}
		for _, pending := range items[i+1:] {
			if pending.ItemID == item.ItemID {
				return ErrReadyItemDuplicate
			}
		}
	}
	for _, item := range items {
		q.items = append(q.items, item)
		q.queued[item.ItemID] = struct{}{}
	}
	q.signal()
	return nil
}

func (q *ReadyQueue) signal() {
	select {
	case q.notify <- struct{}{}:
	default:
	}
}

func (q *ReadyQueue) depth() int {
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.items)
}

// Pull 原子领取前 maxItems 个任务。相同幂等键会返回第一次的完整响应。
func (q *ReadyQueue) Pull(ctx context.Context, identity api.PullIdentity, request api.PullRequest, key string) (api.PullResponse, error) {
	if err := identity.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	if err := request.Validate(); err != nil {
		return api.PullResponse{}, err
	}
	if key == "" {
		return api.PullResponse{}, errors.New("idempotency key is required")
	}
	digestBytes, _ := json.Marshal(request)
	digest := sha256.Sum256(digestBytes)
	digestText := hex.EncodeToString(digest[:])
	deadline := time.NewTimer(time.Duration(request.WaitMS) * time.Millisecond)
	defer deadline.Stop()
	for {
		q.mu.Lock()
		now := time.Now()
		for id, old := range q.idem {
			if now.Sub(old.created) >= 10*time.Minute {
				delete(q.idem, id)
			}
		}
		if old, ok := q.idem[identity.ExecutorID+"\x00"+identity.SessionID+"\x00"+key]; ok {
			q.mu.Unlock()
			if old.digest != digestText {
				return api.PullResponse{}, ErrPullIdempotencyReuse
			}
			return old.response, nil
		}
		if len(q.items) > 0 || request.WaitMS == 0 {
			n := request.MaxItems
			if n > len(q.items) {
				n = len(q.items)
			}
			items := append([]ReadyItem(nil), q.items[:n]...)
			q.items = q.items[n:]
			response := api.PullResponse{Items: make([]api.PullItem, 0, n), QueueDepth: len(q.items)}
			for _, item := range items {
				delete(q.queued, item.ItemID)
				q.inflight[item.ItemID] = item
				response.Items = append(response.Items, api.PullItem{ItemID: item.ItemID, ProjectID: item.ProjectID, TaskType: item.TaskType, Payload: item.Payload, LeaseID: item.LeaseID, LeaseExpiresAt: item.LeaseExpiresAt})
			}
			if len(response.Items) == 0 {
				response.NextPollAfterMS = 200
			}
			q.idem[identity.ExecutorID+"\x00"+identity.SessionID+"\x00"+key] = pullRecord{digest: digestText, response: response, created: now}
			q.mu.Unlock()
			return response, nil
		}
		notify := q.notify
		q.mu.Unlock()
		select {
		case <-notify:
		case <-deadline.C:
			q.mu.Lock()
			response := api.PullResponse{QueueDepth: len(q.items), NextPollAfterMS: 200}
			q.mu.Unlock()
			return response, nil
		case <-ctx.Done():
			return api.PullResponse{}, ctx.Err()
		}
	}
}

func (q *ReadyQueue) Inflight(itemID string) (ReadyItem, bool) {
	q.mu.Lock()
	defer q.mu.Unlock()
	v, ok := q.inflight[itemID]
	return v, ok
}

// Contains 判断项目是否已经在队列或领取中，用于数据库恢复时跳过已存在的派发。
func (q *ReadyQueue) Contains(itemID string) bool {
	q.mu.Lock()
	defer q.mu.Unlock()
	if _, ok := q.queued[itemID]; ok {
		return true
	}
	_, ok := q.inflight[itemID]
	return ok
}

// Finish 删除已结算的在途项。重复调用安全，供后续 Push 结算层使用。
func (q *ReadyQueue) Finish(itemID string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.inflight, itemID)
}

// Return 将尚未完成数据库领取的项目放回队首，避免事务失败时丢失内存项。
func (q *ReadyQueue) Return(items []ReadyItem) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	for _, item := range items {
		if _, ok := q.inflight[item.ItemID]; !ok {
			return ErrReadyItemDuplicate
		}
	}
	for i := len(items) - 1; i >= 0; i-- {
		item := items[i]
		delete(q.inflight, item.ItemID)
		q.items = append([]ReadyItem{item}, q.items...)
		q.queued[item.ItemID] = struct{}{}
	}
	q.signal()
	return nil
}

// Reset 清空派生队列。接管 Core 时先清理旧内存，再从数据库恢复 ready 行。
func (q *ReadyQueue) Reset() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.items = nil
	q.inflight = make(map[string]ReadyItem)
	q.queued = make(map[string]struct{})
	q.idem = make(map[string]pullRecord)
}

func (q *ReadyQueue) Depth() int { return q.depth() }

func (q *ReadyQueue) CapacityReached(max int) bool {
	if max < 1 {
		return true
	}
	return q.Depth() >= max
}

// Pull 从队列领取任务的实现，供 HTTP 适配层调用。
func (q *ReadyQueue) PullItems(ctx context.Context, identity api.PullIdentity, request api.PullRequest, key string) (api.PullResponse, error) {
	return q.Pull(ctx, identity, request, key)
}

// ForgetPull 删除一次尚未完成持久化的领取记录，并将项目退回队首。
func (q *ReadyQueue) ForgetPull(identity api.PullIdentity, key string, items []ReadyItem) error {
	q.mu.Lock()
	defer q.mu.Unlock()
	delete(q.idem, identity.ExecutorID+"\x00"+identity.SessionID+"\x00"+key)
	for i := len(items) - 1; i >= 0; i-- {
		item := items[i]
		if _, ok := q.inflight[item.ItemID]; !ok {
			continue
		}
		delete(q.inflight, item.ItemID)
		q.items = append([]ReadyItem{item}, q.items...)
		q.queued[item.ItemID] = struct{}{}
	}
	q.signal()
	return nil
}
