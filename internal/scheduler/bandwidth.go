package scheduler

import (
	"math"
	"math/bits"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// Bandwidth 用字节/秒表示两个独立方向。容量由节点按安全值上报。
type Bandwidth struct{ RX, TX int64 }

func perSecond(n, ms int64) int64 {
	if n <= 0 {
		return 0
	}
	if ms <= 0 {
		return math.MaxInt64
	}
	hi, lo := bits.Mul64(uint64(n), 1000)
	if hi >= uint64(ms) {
		return math.MaxInt64
	}
	v, rem := bits.Div64(hi, lo, uint64(ms))
	if v >= math.MaxInt64 {
		return math.MaxInt64
	}
	if rem != 0 {
		v++
	}
	return int64(v)
}

func (e Estimate) Demand() Bandwidth {
	return Bandwidth{perSecond(e.Usage[api.DownloadBytes], e.DurationMS), perSecond(e.Usage[api.UploadBytes], e.DurationMS)}
}

func (b *Bandwidth) Reserve(d Bandwidth) {
	b.RX += min(math.MaxInt64-b.RX, d.RX)
	b.TX += min(math.MaxInt64-b.TX, d.TX)
}

type linkBudget struct{ capacity, free Bandwidth }

func newLinkBudget(e *ExecutorState) *linkBudget {
	h := e.LatestSnapshot
	c := Bandwidth{*h.Capacity.RxBytesPerSec, *h.Capacity.TxBytesPerSec}
	return &linkBudget{c, Bandwidth{
		max(0, max(0, c.RX-*h.Used.RxBytesPerSec)-e.Pending.RX),
		max(0, max(0, c.TX-*h.Used.TxBytesPerSec)-e.Pending.TX),
	}}
}

// 已经等待一个提级周期的大单只阻止同方向继续挤占。绝不为超出整机容量的任务留位。
func (q *Queue) drain(r Round, gates map[string]admission) map[string]Bandwidth {
	held := map[string]Bandwidth{}
	for k, g := range q.groups {
		state := r.Groups[k.group]
		if !state.available() || len(g.waiting.items) == 0 {
			continue
		}
		gate, ok := gates[k.kind]
		if !ok {
			gate = q.policy.admission(r, k.kind)
			gates[k.kind] = gate
		}
		b := gate.node.budget
		if b == nil || gate.exhausted&k.positive != 0 {
			continue
		}
		age := time.Duration(state.AgingAfterMS) * time.Millisecond
		if r.Now.Sub(g.waiting.items[0].ready) < age {
			continue
		}
		e := g.waiting.first(func(e *entry) bool {
			d := e.cost.Demand()
			return !r.Unsettled[e.id] && gate.fits(e, &Selection{}) && d.RX <= b.capacity.RX && d.TX <= b.capacity.TX
		})
		if e == nil || r.Now.Sub(e.ready) < age {
			continue
		}
		d := e.cost.Demand()
		h := held[gate.node.id]
		if d.RX > b.free.RX {
			h.RX = b.free.RX
		}
		if d.TX > b.free.TX {
			h.TX = b.free.TX
		}
		held[gate.node.id] = h
	}
	return held
}

func (n nodeChoice) allows(e *entry, held Bandwidth, result *Selection) bool {
	b := n.budget
	if b == nil {
		return true
	}
	d := e.cost.Demand()
	if d.RX > b.capacity.RX || d.TX > b.capacity.TX {
		if result.Oversize == "" {
			result.Oversize = e.id
		}
		return false
	}
	return d.RX <= b.free.RX-held.RX && d.TX <= b.free.TX-held.TX
}
