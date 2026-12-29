package postgres

import (
	"container/heap"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

const day = 24 * time.Hour

// 每个任务只保留一份可撤销的贡献。-1 表示资源维度缺测，0 是有效测量。
type observation struct {
	id                                                   string
	group                                                d.Group
	save, incremental, success                           bool
	at, applied                                          time.Time
	objects, workers, download, upload, worker, duration int64
	band                                                 int
	project                                              d.ProjectID
	reason                                               d.RepairReason
	round                                                d.RepairRound
	extension                                            string
	page, pageAdded, added                               d.Count
	from, to                                             *time.Time
	confirmed                                            *bool
	positive, total                                      d.Count
}

type bucket struct {
	overall           bool
	group             d.Group
	save, incremental bool
	band              int
	page              d.Count
	reason            d.RepairReason
	round             d.RepairRound
	extension         string
	project           d.ProjectID
}
type aggregates struct {
	tasks            int
	down, up, worker distribution
	times            map[int64]*distribution
}
type counts struct {
	yes, total, added d.Count
	span              time.Duration
}
type index struct {
	ranges    map[d.RangeID]*scanRange
	batchTime time.Time
	resources map[bucket]*aggregates
	outcomes  map[bucket]counts
	active    map[string]*entry
	due       deadlines
	asOf      time.Time
}

func newIndex() *index {
	return &index{ranges: make(map[d.RangeID]*scanRange), resources: make(map[bucket]*aggregates), outcomes: make(map[bucket]counts), active: make(map[string]*entry)}
}

func resourcesKeys(b bucket, objects int64) (usage, upload, duration bucket) {
	base := bucket{group: b.group, save: b.save}
	switch b.group {
	case d.GroupDiscovery, d.GroupRefresh, d.GroupRescan:
		usage = base
		usage.band = b.band
		duration = base
		if b.group != d.GroupRefresh {
			duration.band = d.DurationBucket(d.Count(objects))
		}
		return usage, base, duration
	case d.GroupRepair:
		duration = base
		duration.extension = b.extension
		b.extension = ""
		return b, b, duration
	default:
		duration = b
		duration.page = 0
		return b, b, duration
	}
}

func (x *index) data(k bucket) *aggregates {
	a := x.resources[k]
	if a == nil {
		a = &aggregates{}
		x.resources[k] = a
	}
	return a
}

func (x *index) usage(b bucket, o *observation, delta int) {
	if o.objects <= 0 {
		return
	}
	k, u, t := resourcesKeys(b, o.objects)
	a := x.data(k)
	a.down.change(fraction{o.download, o.objects}, o.group == d.GroupArchive || o.group == d.GroupRepair, delta)
	a.worker.change(fraction{o.worker, o.objects}, false, delta)
	up := x.data(u)
	up.tasks += delta
	up.up.change(fraction{o.upload, o.objects}, true, delta)
	byWorker := b.group == d.GroupDiscovery || b.group == d.GroupRescan
	if o.success && o.duration > 0 && (!byWorker || o.workers > 0) {
		w := int64(0)
		if byWorker {
			w = o.workers
		}
		a := x.data(t)
		if a.times == nil {
			a.times = make(map[int64]*distribution)
		}
		if a.times[w] == nil {
			a.times[w] = &distribution{}
		}
		a.times[w].change(fraction{o.duration, 1}, false, delta)
		if a.times[w].count == 0 {
			delete(a.times, w)
		}
	}
	if delta < 0 {
		for _, key := range []bucket{k, u, t} {
			if v := x.resources[key]; v != nil && v.tasks == 0 && v.down.count == 0 && v.worker.count == 0 && len(v.times) == 0 {
				delete(x.resources, key)
			}
		}
	}
}

func (x *index) history(b bucket, n d.Count) *d.UsageHistory {
	k, u, t := resourcesKeys(b, int64(n))
	h := &d.UsageHistory{Durations: make(map[d.Count]d.UsageStatistic)}
	if a := x.resources[k]; a != nil {
		h.Download = a.down.read()
		h.Worker = a.worker.read()
	}
	if a := x.resources[u]; a != nil {
		h.Upload = a.up.read()
		h.Tasks = d.Count(a.tasks)
	}
	if a := x.resources[t]; a != nil {
		for w, v := range a.times {
			h.Durations[d.Count(w)] = v.read()
		}
	}
	return h
}

func (x *index) update(k bucket, c counts, sign int) {
	v := x.outcomes[k]
	v.total += c.total * d.Count(sign)
	v.yes += c.yes * d.Count(sign)
	v.added += c.added * d.Count(sign)
	v.span += c.span * time.Duration(sign)
	if v == (counts{}) {
		delete(x.outcomes, k)
	} else {
		x.outcomes[k] = v
	}
}

func outcomeKeys(b bucket) (bucket, bucket) {
	all := bucket{group: b.group, overall: true}
	switch b.group {
	case d.GroupRefresh:
		all.band = b.band
	case d.GroupRepair:
		all.reason = b.reason
		b.extension = ""
	case d.GroupComments:
		all.incremental = b.incremental
	}
	return b, all
}

func (x *index) result(b bucket, o *observation, delta int) {
	if o.group == d.GroupDiscovery {
		return
	}
	c := counts{yes: o.positive, total: o.total}
	switch o.group {
	case d.GroupRefresh:
		b.project = o.project
		b.save = false
	case d.GroupRescan:
		b.save = false
	default:
		if o.save || o.confirmed == nil {
			return
		}
		c.total = 1
		if *o.confirmed {
			c.yes = 1
			c.added = o.pageAdded
		}
	}
	if c.total == 0 {
		return
	}
	local, all := outcomeKeys(b)
	x.update(local, c, delta)
	x.update(all, c, delta)
}

func (x *index) collection(g d.Group, id d.ProjectID, in *d.CollectionInputs) {
	b := bucket{group: g, incremental: in.Incremental, page: in.Page, reason: in.Reason, round: in.Round, extension: in.Extension}
	local, all := outcomeKeys(b)
	a, c := x.outcomes[local], x.outcomes[all]
	if g == d.GroupComments {
		if a.total == 0 {
			a = c
		}
		growth := x.outcomes[bucket{group: g, project: id}]
		in.Growth = growth.added
		in.Days = growth.span.Hours() / 24
		in.Added = a.added
	}
	in.Confirmed, in.Success, in.Total, in.Saved = a.total, a.yes, c.total, c.yes
	b.save = in.SaveOnly
	in.History = x.history(b, 1)
}

// 一个任务可能有几个不同的到期时间。堆中仅排下一次变化，替换时直接移除旧节点。
type entry struct {
	observation
	next time.Time
	pos  int
	mask uint8
}

const (
	usageWindow uint8 = 1 << iota
	outcomeWindow
	growthWindow
)

type deadlines []*entry

func (q deadlines) Len() int { return len(q) }

func (q deadlines) Less(i, j int) bool { return q[i].next.Before(q[j].next) }

func (q deadlines) Swap(i, j int) { q[i], q[j] = q[j], q[i]; q[i].pos = i; q[j].pos = j }

func (q *deadlines) Push(v any) { e := v.(*entry); e.pos = len(*q); *q = append(*q, e) }

func (q *deadlines) Pop() any { n := len(*q) - 1; e := (*q)[n]; (*q)[n] = nil; *q = (*q)[:n]; return e }

func (x *index) transition(e *entry, mask uint8) {
	b := bucket{group: e.group, save: e.save, incremental: e.incremental, page: e.page, reason: e.reason, round: e.round, extension: e.extension, band: e.band}
	for changed := mask ^ e.mask; changed != 0; changed &= changed - 1 {
		bit := changed & -changed
		delta := -1
		if mask&bit != 0 {
			delta = 1
		}
		switch bit {
		case usageWindow:
			x.usage(b, &e.observation, delta)
		case outcomeWindow:
			x.result(b, &e.observation, delta)
		case growthWindow:
			x.update(bucket{group: e.group, project: e.project}, counts{added: e.added, span: e.to.Sub(*e.from)}, delta)
		}
	}
	e.mask = mask
}

func (x *index) schedule(e *entry) {
	e.next = time.Time{}
	var mask uint8
	window := func(bit uint8, start, end time.Time) {
		if end.Before(start) || end.Before(x.asOf) {
			return
		}
		next := start
		if !start.After(x.asOf) {
			mask |= bit
			next = end.Add(time.Nanosecond)
		}
		if e.next.IsZero() || next.Before(e.next) {
			e.next = next
		}
	}
	start := e.at.Add(time.Nanosecond)
	if e.applied.After(start) {
		start = e.applied
	}
	end := e.at.Add(30 * day)
	window(usageWindow, start, end)
	switch e.group {
	case d.GroupRescan:
		window(outcomeWindow, start, e.at.Add(90*day))
	case d.GroupComments:
		window(outcomeWindow, start, e.at.Add(7*day))
		if e.from != nil && e.to != nil {
			if e.from.Before(e.at) {
				end = e.from.Add(30 * day)
			}
			if !e.to.Before(start) {
				start = e.to.Add(time.Nanosecond)
			}
			window(growthWindow, start, end)
		}
	case d.GroupDiscovery:
	default:
		window(outcomeWindow, start, end)
	}
	x.transition(e, mask)
	if e.next.IsZero() {
		delete(x.active, e.id)
		return
	}
	x.active[e.id] = e
	heap.Push(&x.due, e)
}

func (x *index) replace(o observation) {
	if o.group != d.GroupRefresh && o.group != d.GroupRescan {
		o.band = 0
	}
	if old := x.active[o.id]; old != nil {
		heap.Remove(&x.due, old.pos)
		x.transition(old, 0)
		delete(x.active, o.id)
	}
	if o.group != "" {
		x.schedule(&entry{observation: o})
	}
}

func (x *index) advance(now time.Time) {
	x.asOf = now
	for len(x.due) > 0 && !x.due[0].next.After(now) {
		x.schedule(heap.Pop(&x.due).(*entry))
	}
}
