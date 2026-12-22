package scheduler

import (
	"container/heap"
	"errors"
	"maps"
	"slices"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// Policy 在同一队列生命周期内固定。切换参考窗口、容量或任务类型时从等待记录重建。
type Policy struct {
	Capacities   map[string]Estimate   // 按组指定同一窗口的评分容量，与当前余额分开
	Types        map[string]TypePolicy // 完整任务版本及资源池绑定
	HeartbeatTTL time.Duration         // 心跳和监控样本允许的最大年龄
	MaxPressure  float64               // 可选的物理资源占用率上限。零表示依赖节点主动拒单
	Weights      LoadWeights           // 非主导资源的相对权重，省略时等权
}

// Queue 是单写者维护的派生索引。调用方串行应用提交、终态和派发事务的结果。
type Queue struct {
	policy         Policy
	now            time.Time              // 最近一次选取时刻
	entries        map[string]*entry      // 任务 ID 到所有堆位置
	groups         map[string]*groupQueue // 每组的三个排序索引
	future, expiry taskHeap               // 尚未就绪和所有带失效时间的任务
}

type groupQueue struct {
	due, waiting, benefit taskHeap // 最晚启动、就绪和单位收益
}

type entry struct {
	id, group, kind string          // 稳定任务 ID、组和完整类型
	ready           time.Time       // 创建和允许执行中较晚的时刻
	latest          time.Time       // 期望完成时刻减校准耗时，尚未扣派发余量
	expires         time.Time       // 未设置时为零值
	cost            Estimate        // 本次采用的校准估计
	rank            density         // 固定窗口内的收益密度
	pos             [indexCount]int // 各堆下标，-1 表示不在该堆中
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
		if a.rank.free != b.rank.free {
			return a.rank.free
		}
		if c := a.rank.value.Cmp(&b.rank.value); c != 0 {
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

// first 临时移开受阻的堆顶，选完即恢复，不丢失暂缺预算或执行器的任务。
func (h *taskHeap) first(accept func(*entry) bool) *entry {
	var skipped []*entry
	var found *entry
	for len(h.items) > 0 {
		if accept(h.items[0]) {
			found = h.items[0]
			break
		}
		skipped = append(skipped, heap.Pop(h).(*entry))
	}
	for _, e := range skipped {
		heap.Push(h, e)
	}
	return found
}

// NewQueue 复制固定输入，避免调用方原地修改容量或默认用量破坏已有堆顺序。
func NewQueue(p Policy) (*Queue, error) {
	if p.HeartbeatTTL <= 0 || len(p.Capacities) == 0 || len(p.Types) == 0 {
		return nil, errors.New("missing scheduler policy")
	}
	if !(p.MaxPressure >= 0 && p.MaxPressure <= 1) {
		return nil, errors.New("invalid executor pressure limit")
	}
	if err := p.Weights.normalize(); err != nil {
		return nil, err
	}
	p.Capacities = maps.Clone(p.Capacities)
	groups := make(map[string]*groupQueue)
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
		groups[id] = &groupQueue{
			due:     taskHeap{order: byLatest},
			waiting: taskHeap{order: byReady},
			benefit: taskHeap{order: byBenefit},
		}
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
// 输入无效时保留原索引。终态、已领取或已取消的记录从所有索引删除。
func (q *Queue) Upsert(t Task, f Forecast) (missing []string, err error) {
	if t.ID == "" {
		return nil, errors.New("empty task ID")
	}
	if t.Status != api.TaskQueued {
		q.Remove(t.ID)
		return nil, nil
	}
	s := t.Spec
	profile, ok := q.policy.Types[s.TaskType]
	if !ok || q.groups[s.Group] == nil || s.ExpectedValue < 0 || s.EligibleAt.IsZero() || t.CreatedAt.IsZero() {
		return nil, errors.New("invalid queued task or unregistered type or group")
	}
	cost, err := effective(s, profile.Defaults, f)
	if err != nil {
		return nil, err
	}
	rank, missing, err := score(s.ExpectedValue, cost, q.policy.Capacities[s.Group], profile.AllowZeroCost)
	if err != nil {
		return nil, err
	}
	e := &entry{
		id:    t.ID,
		group: s.Group,
		kind:  s.TaskType,
		ready: s.EligibleAt.UTC(),
		rank:  rank,
		cost:  cost,
	}
	for i := range e.pos {
		e.pos[i] = -1
	}
	if t.CreatedAt.After(e.ready) {
		e.ready = t.CreatedAt.UTC()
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
	g := q.groups[e.group]
	heap.Push(&g.waiting, e)
	heap.Push(&g.benefit, e)
	if !e.latest.IsZero() && !e.latest.Before(q.now) {
		heap.Push(&g.due, e)
	}
}

// Remove 用于已成功占位、取消或完成的任务。重复通知无副作用。
func (q *Queue) Remove(id string) {
	e := q.entries[id]
	if e == nil {
		return
	}
	g := q.groups[e.group]
	g.waiting.remove(e)
	g.benefit.remove(e)
	g.due.remove(e)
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
