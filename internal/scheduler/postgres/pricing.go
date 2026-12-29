package postgres

import (
	"container/list"
	"context"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// 类型内按最后估价顺序排列。更新模型只推进代次，连续更新不重置扫描位置。
// 普通轮次最多重估 512 项，避免在持有状态行锁时遍历整个积压队列。
const repriceLimit = 512

type pricingIndex struct {
	byID  map[string]*list.Element
	kinds map[string]*priceLane
}
type priceLane struct {
	tasks   list.List
	version uint64
}
type priceInput struct {
	version             uint64
	id, kind, group     string
	ready, created      time.Time
	retry, due, expires *time.Time
	value               int64
	usage               api.ResourceVector
	duration            *int64
}

func newPricingIndex() pricingIndex {
	return pricingIndex{byID: make(map[string]*list.Element), kinds: make(map[string]*priceLane)}
}

func (p *pricingIndex) remove(id string) {
	e := p.byID[id]
	if e == nil {
		return
	}
	k := e.Value.(*priceInput).kind
	lane := p.kinds[k]
	lane.tasks.Remove(e)
	delete(p.byID, id)
	if lane.tasks.Len() == 0 {
		delete(p.kinds, k)
	}
}

// 数据来自 scanTask，估价字段由本实例独占，保留原值避免重复乘校准系数。
func (p *pricingIndex) put(t scheduler.Task) {
	p.remove(t.ID)
	s := t.Spec
	lane := p.kinds[s.TaskType]
	if lane == nil {
		lane = new(priceLane)
		p.kinds[s.TaskType] = lane
	}
	p.byID[t.ID] = lane.tasks.PushBack(&priceInput{version: lane.version, id: t.ID, kind: s.TaskType, group: s.Group,
		ready: s.EligibleAt, created: t.CreatedAt, retry: t.RetryAt, due: s.DueAt, expires: s.ExpiresAt,
		value: s.ExpectedValue, usage: s.EstimatedUsage, duration: s.EstimatedDurationMS})
}

func (p *pricingIndex) invalidate(kinds []string) {
	for _, kind := range kinds {
		if lane := p.kinds[kind]; lane != nil {
			lane.version++
		}
	}
}

func (c *Core) reprice(ctx context.Context) {
	remaining := repriceLimit
	for remaining > 0 {
		progressed := false
		for kind, lane := range c.pricing.kinds {
			e := lane.tasks.Front()
			v := e.Value.(*priceInput)
			if v.version == lane.version {
				continue
			}
			t := scheduler.Task{ID: v.id, CreatedAt: v.created, RetryAt: v.retry, Status: api.TaskQueued,
				Spec: api.TaskSpec{TaskType: kind, Group: v.group, EligibleAt: v.ready, DueAt: v.due, ExpiresAt: v.expires,
					ExpectedValue: v.value, EstimatedUsage: v.usage, EstimatedDurationMS: v.duration}}
			c.rankTask(ctx, t, c.forecasts[kind])
			v.version = lane.version
			lane.tasks.MoveToBack(e)
			progressed = true
			remaining--
			if remaining == 0 {
				return
			}
		}
		if !progressed {
			return
		}
	}
}
