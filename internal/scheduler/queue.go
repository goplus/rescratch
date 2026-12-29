package scheduler

import (
	"container/heap"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// Policy 在同一队列生命周期内固定。切换参考窗口、容量或任务类型时从等待记录重建。
type Policy struct {
	BandwidthMode string                // 空或 off 保持旧策略，observe 只记录建议，enforce 实际限制
	Capacities    map[string]Estimate   // 按组指定同一窗口的评分容量，与当前余额分开
	Types         map[string]TypePolicy // 完整任务版本及资源池绑定
	LeaseTTL      time.Duration         // 单次派发租约，省略时沿用心跳时限
	HeartbeatTTL  time.Duration         // 心跳和监控样本允许的最大年龄
	MaxAttempts   int                   // 允许的执行尝试次数，零使用默认值 3
	MaxPressure   float64               // 可选的物理资源占用率上限。零表示依赖节点主动拒单
	Weights       LoadWeights           // 非主导资源的相对权重，省略时等权
}

// Queue 是单写者维护的派生索引。调用方串行应用提交、终态和派发事务的结果。
type Queue struct {
	policy         Policy
	now            time.Time                // 最近一次选取时刻
	entries        map[string]*entry        // 任务 ID 到所有堆位置
	groups         map[queueKey]*groupQueue // 同组按类型和正用量维度分开维护排序索引
	round          uint64                   // 本次筛选的缓存代次
	future, expiry taskHeap                 // 尚未就绪和所有带失效时间的任务
}

// 同一类型的任务可能有不同成本。区分正用量和零用量，预算耗尽时仍能选出零用量任务。
type queueKey struct {
	group, kind string // 计费组和完整任务类型
	positive    uint8  // 需要正额度的累计资源集合
}

func resourceBit(resource string) uint8 {
	switch resource {
	case api.HTTPRequests:
		return 1
	case api.DownloadBytes:
		return 2
	case api.UploadBytes:
		return 4
	case api.WorkerMS:
		return 8
	}
	return 0
}

type groupQueue struct {
	due, waiting, benefit taskHeap // 最晚启动、就绪和单位收益
}

type entry struct {
	id       string          // 稳定任务 ID
	queueKey                 // 所属排序索引
	rejected uint64          // 本轮已确认不可执行，跨堆复用
	ready    time.Time       // 创建、允许执行和重试时间中的最晚时刻
	latest   time.Time       // 期望完成时刻减校准耗时，尚未扣派发余量
	expires  time.Time       // 未设置时为零值
	cost     Estimate        // 本次采用的校准估计
	rank     density         // 固定窗口内的收益密度
	pos      [indexCount]int // 各堆下标，-1 表示不在该堆中
}

type index int

const (
	byReady index = iota
	byLatest
	byBenefit
	byExpiry
	byFuture
	indexCount
)

type taskHeap struct {
	order index    // 决定比较规则及位置槽
	items []*entry // 共享任务记录
}

func (h *taskHeap) Len() int { return len(h.items) }

func (h *taskHeap) Less(i, j int) bool { return before(h.order, h.items[i], h.items[j]) }

func before(order index, a, b *entry) bool {
	switch order {
	case byLatest:
		if !a.latest.Equal(b.latest) {
			return a.latest.Before(b.latest)
		}
	case byExpiry:
		if !a.expires.Equal(b.expires) {
			return a.expires.Before(b.expires)
		}
	case byBenefit:
		if c := a.rank.compare(b.rank); c != 0 {
			return c > 0
		}
	}
	if !a.ready.Equal(b.ready) {
		return a.ready.Before(b.ready)
	}
	return a.id < b.id
}

func (h *taskHeap) Swap(i, j int) {
	h.items[i], h.items[j] = h.items[j], h.items[i]
	h.items[i].pos[h.order] = i
	h.items[j].pos[h.order] = j
}

func (h *taskHeap) Push(v any) {
	e := v.(*entry)
	e.pos[h.order] = len(h.items)
	h.items = append(h.items, e)
}

func (h *taskHeap) Pop() any {
	i := len(h.items) - 1
	e := h.items[i]
	h.items[i] = nil
	h.items = h.items[:i]
	e.pos[h.order] = -1
	return e
}

func (h *taskHeap) remove(e *entry) {
	if i := e.pos[h.order]; i >= 0 {
		heap.Remove(h, i)
	}
}

// first 在堆上查找排序最靠前的可执行任务。堆顶可用时直接返回，
// 已找到的候选优于子树根时跳过整棵子树。遍历不修改堆和位置索引。
func (h *taskHeap) first(accept func(*entry) bool) *entry {
	return h.search(0, nil, accept)
}

func (h *taskHeap) search(i int, best *entry, accept func(*entry) bool) *entry {
	if i >= len(h.items) {
		return best
	}
	e := h.items[i]
	if best != nil && !before(h.order, e, best) {
		return best
	}
	if accept(e) {
		return e
	}
	best = h.search(2*i+1, best, accept)
	return h.search(2*i+2, best, accept)
}

// NewQueue 复制固定输入，避免调用方原地修改容量或默认用量破坏已有堆顺序。
func NewQueue(p Policy) (*Queue, error) {
	if p.HeartbeatTTL <= 0 || len(p.Capacities) == 0 || len(p.Types) == 0 {
		return nil, errors.New("missing scheduler policy")
	}
	switch p.BandwidthMode {
	case "", "off", "observe", "enforce":
	default:
		return nil, errors.New("invalid bandwidth mode")
	}
	if !(p.MaxPressure >= 0 && p.MaxPressure <= 1) {
		return nil, errors.New("invalid executor pressure limit")
	}
	if err := p.Weights.normalize(); err != nil {
		return nil, err
	}
	p.Capacities = maps.Clone(p.Capacities)
	groups := make(map[queueKey]*groupQueue)
	for id, c := range p.Capacities {
		if id == "" || c.DurationMS < 0 || c.Usage.Validate() != nil || (c.DurationMS == 0 && len(c.Usage) == 0) {
			return nil, errors.New("invalid scoring capacity")
		}
		for _, v := range c.Usage {
			if v <= 0 {
				return nil, errors.New("non-positive scoring capacity")
			}
		}
		c.Usage = maps.Clone(c.Usage)
		p.Capacities[id] = c
	}
	p.Types = maps.Clone(p.Types)
	for name, profile := range p.Types {
		if name == "" || profile.Defaults.validate() != nil {
			return nil, errors.New("invalid task type defaults")
		}
		profile.ResourcePoolIDs = slices.Clone(profile.ResourcePoolIDs)
		profile.Defaults.Usage = maps.Clone(profile.Defaults.Usage)
		p.Types[name] = profile
	}
	return &Queue{
		policy:  p,
		entries: make(map[string]*entry),
		groups:  groups,
		future:  taskHeap{order: byFuture},
		expiry:  taskHeap{order: byExpiry},
	}, nil
}

// Upsert 接受已登记任务。缺估计时仅维护过期索引，补齐后重新调用。
// 输入无效时保留原索引。非 queued 状态的记录从所有索引删除。
func (q *Queue) Upsert(t Task, f Forecast) (missing []string, err error) {
	if t.ID == "" {
		return nil, errors.New("empty task ID")
	}
	if t.Status != api.TaskQueued {
		q.Remove(t.ID)
		return nil, nil
	}
	s := t.Spec
	if t.CreatedAt.IsZero() {
		return nil, fmt.Errorf("%w: created_at for task %q", ErrInvalidTaskTime, t.ID)
	}
	cost, rank, missing, err := q.policy.evaluate(s, f)
	if err != nil {
		return nil, fmt.Errorf("task %q: %w", t.ID, err)
	}
	key := queueKey{group: s.Group, kind: s.TaskType}
	if len(q.policy.Types[s.TaskType].ResourcePoolIDs) > 0 {
		for resource, n := range cost.Usage {
			if n > 0 {
				key.positive |= resourceBit(resource)
			}
		}
	}
	e := &entry{
		id:       t.ID,
		queueKey: key,
		ready:    s.EligibleAt.UTC(),
		rank:     rank,
		cost:     cost,
	}
	for i := range e.pos {
		e.pos[i] = -1
	}
	if t.CreatedAt.After(e.ready) {
		e.ready = t.CreatedAt.UTC()
	}
	if t.RetryAt != nil && t.RetryAt.After(e.ready) {
		e.ready = t.RetryAt.UTC()
	}
	if s.DueAt != nil {
		e.latest = s.DueAt.UTC().Add(-time.Duration(cost.DurationMS) * time.Millisecond)
	}
	q.Remove(t.ID)
	q.entries[t.ID] = e
	if s.ExpiresAt != nil {
		e.expires = s.ExpiresAt.UTC()
		heap.Push(&q.expiry, e)
	}
	if len(missing) == 0 {
		if e.ready.After(q.now) {
			heap.Push(&q.future, e)
		} else {
			q.activate(e)
		}
	}
	return missing, nil
}

func (q *Queue) activate(e *entry) {
	g := q.groups[e.queueKey]
	if g == nil {
		g = &groupQueue{
			due:     taskHeap{order: byLatest},
			waiting: taskHeap{order: byReady},
			benefit: taskHeap{order: byBenefit},
		}
		q.groups[e.queueKey] = g
	}
	heap.Push(&g.waiting, e)
	heap.Push(&g.benefit, e)
	if !e.latest.IsZero() && !e.latest.Before(q.now) {
		heap.Push(&g.due, e)
	}
}

// Quarantine 隔离无法按当前策略估价的存量任务。移除旧排名，只保留到期处理。
func (q *Queue) Quarantine(t Task) {
	q.Remove(t.ID)
	if t.Status != api.TaskQueued || t.Spec.ExpiresAt == nil {
		return
	}
	e := &entry{id: t.ID, expires: t.Spec.ExpiresAt.UTC()}
	for i := range e.pos {
		e.pos[i] = -1
	}
	q.entries[t.ID] = e
	heap.Push(&q.expiry, e)
}

// Remove 用于已成功占位、取消或完成的任务。重复通知无副作用。
func (q *Queue) Remove(id string) {
	e := q.entries[id]
	if e == nil {
		return
	}
	if e.pos[byReady] >= 0 {
		g := q.groups[e.queueKey]
		g.waiting.remove(e)
		g.benefit.remove(e)
		g.due.remove(e)
		if g.waiting.Len() == 0 {
			delete(q.groups, e.queueKey)
		}
	}
	q.future.remove(e)
	q.expiry.remove(e)
	delete(q.entries, id)
}

func (q *Queue) advance(now time.Time) []string {
	q.now = now
	var expired []string
	for len(q.expiry.items) > 0 && !q.expiry.items[0].expires.After(now) {
		id := q.expiry.items[0].id
		expired = append(expired, id)
		q.Remove(id)
	}
	for len(q.future.items) > 0 && !q.future.items[0].ready.After(now) {
		q.activate(heap.Pop(&q.future).(*entry))
	}
	return expired
}
