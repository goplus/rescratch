package scheduler

import (
	"container/heap"
	"errors"
	"maps"
	"math"
	"math/bits"
	"slices"
	"time"
)

type GroupState struct {
	SchedulingGroup     // 当前公平窗口的进度和配置
	Occupied        int // 尚未结算的尝试数
}

// Round 是同一时刻的只读快照。调用方负责在窗口切换后提供新余额。
type Round struct {
	Now       time.Time               // 决策时刻，队列内不得倒退
	State     SchedulerState          // 插队计数、临期准线和派发安全余量
	Groups    map[string]GroupState   // 按组 ID 查找
	Pools     map[string]ResourcePool // 按池 ID 查找
	Executors []ExecutorState         // 已完成会话校验的可见节点
	Unsettled map[string]bool         // 仍有未结算尝试的任务 ID
}

type Tier string

const (
	TierUrgent Tier = "urgent" // 临期
	TierAging  Tier = "aging"  // 已达到等待补偿阈值
	TierNormal Tier = "normal" // 按收益密度排序
)

type Choice struct {
	TaskID     string         // 建议领取的任务
	GroupID    string         // 公平计费归属
	ExecutorID string         // 建议占用一个执行位的节点
	Load       float64        // 节点的综合负载
	Effective  Estimate       // 预留和后续校准的依据
	Slack      *time.Duration // 扣除安全余量，可负。未设置期望时间时为空
	Tier       Tier           // 任务本身的组内层级，满额提前派发时也保留原层级
	Jump       bool           // 本次是否改变了原本获选的组
	NextState  SchedulerState // 仅在成功占位的事务中应用插队计数
}

type Selection struct {
	Choice  *Choice             // 暂无可执行任务时为空
	Expired []string            // 本轮从索引移除的过期任务，交由调用方确认终态
	Missing map[string][]string // 检查共享窗口时发现的缺失用量，按任务 ID 返回
}

func (g GroupState) available() bool {
	return g.Enabled && g.Weight > 0 && g.BillingResource == "slot_ms" && g.Occupied >= 0 && g.Occupied < int(g.MaxConcurrency) &&
		g.FairnessReservedUsage >= 0 && g.FairnessSettledUsage >= 0 && g.AgingAfterMS >= 0 && g.AgingAfterMS <= maxMillis
}

// 用 128 位交叉乘积比较 (C+R)/W，避免 int64 溢出和 float64 精度丢失。
func lessProgress(a, b GroupState) bool {
	x := uint64(a.FairnessSettledUsage) + uint64(a.FairnessReservedUsage)
	y := uint64(b.FairnessSettledUsage) + uint64(b.FairnessReservedUsage)
	ah, al := bits.Mul64(x, uint64(b.Weight))
	bh, bl := bits.Mul64(y, uint64(a.Weight))
	if ah != bh {
		return ah < bh
	}
	if al != bl {
		return al < bl
	}
	return a.ID < b.ID
}

func (r Round) fits(e *entry, ids []string, result *Selection) bool {
	if r.Unsettled[e.id] {
		return false
	}
	var missing []string
	fits := true
	for _, id := range ids {
		p, ok := r.Pools[id]
		if !ok || !p.Enabled || p.Capacity <= 0 || p.Reserved < 0 || p.Consumed < 0 ||
			(p.CooldownUntil != nil && r.Now.Before(*p.CooldownUntil)) {
			return false
		}
		switch p.Mode {
		case "window":
			if (p.WindowStartedAt != nil && r.Now.Before(*p.WindowStartedAt)) ||
				(p.WindowEndsAt != nil && !r.Now.Before(*p.WindowEndsAt)) {
				return false
			}
			n, ok := e.cost.Usage[p.Resource]
			if !ok {
				missing = append(missing, p.Resource)
			}
			if p.Consumed > p.Capacity || n > p.Capacity-p.Consumed-p.Reserved {
				fits = false
			}
		case "concurrency":
			if p.Reserved >= p.Capacity {
				return false
			}
		case "rate":
			// 逐请求限速由共享限速器执行，任务总请求数不与 RPS 比较。
		default:
			return false
		}
	}
	if len(missing) > 0 {
		if result.Missing == nil {
			result.Missing = make(map[string][]string)
		}
		slices.Sort(missing)
		result.Missing[e.id] = slices.Compact(missing)
		return false
	}
	return fits
}

// 常规派发次数向上取整，避免非整数比率超发。零比例停用跨组插队。
func normalPerCredit(p float64) int64 {
	if p == 0 {
		return 0
	}
	n := math.Ceil(1/p) - 1
	if n >= 1<<63 {
		return math.MaxInt64
	}
	return max(1, int64(n))
}

func afterDispatch(s SchedulerState, jump bool) SchedulerState {
	if jump {
		s.EmergencyCredit--
		return s
	}
	need := normalPerCredit(s.EmergencyRatio)
	if need == 0 || s.EmergencyCreditLimit == 0 {
		return s
	}
	if s.NormalDispatchCount >= need-1 {
		s.NormalDispatchCount = 0
		// 比例超过一半时，一个常规派发可以恢复多次额度，向下取整。
		gain := max(1, int64(math.Floor(s.EmergencyRatio/(1-s.EmergencyRatio))))
		s.EmergencyCredit += min(gain, s.EmergencyCreditLimit-s.EmergencyCredit)
	} else {
		s.NormalDispatchCount++
	}
	return s
}

// candidates 同时返回本组按三层规则获选的任务和可竞争跨组额度的最早任务。
// 额度已满时，后者可以尚未临期，两者可能不同。
func (g *groupQueue) candidates(now, guarded, urgentBefore time.Time, age time.Duration, full bool, accept func(*entry) bool) (regular, timed *entry, tier Tier) {
	// 已预计迟到的任务继续留在等待和收益堆。安全余量单独比较，以便下一轮缩短。
	for len(g.due.items) > 0 && g.due.items[0].latest.Before(now) {
		heap.Pop(&g.due)
	}
	if len(g.due.items) > 0 && (full || g.due.items[0].latest.Before(urgentBefore)) {
		timed = g.due.first(func(e *entry) bool { return !e.latest.Before(guarded) && accept(e) })
		if timed != nil && timed.latest.Before(urgentBefore) {
			return timed, timed, TierUrgent
		}
	}
	if len(g.waiting.items) > 0 && now.Sub(g.waiting.items[0].ready) >= age {
		oldest := g.waiting.first(accept)
		if oldest != nil && now.Sub(oldest.ready) >= age {
			return oldest, timed, TierAging
		}
	}
	return g.benefit.first(accept), timed, TierNormal
}

// Next 只推荐一条任务。除推进时间索引、移除过期任务外，不消费队列或更改输入快照。
// 占位失败可在同一时刻重选。成功后调用 Remove，并在下一轮使用已提交的进度。
func (q *Queue) Next(r Round) (Selection, error) {
	s := r.State
	if r.Now.IsZero() || r.Now.Before(q.now) || s.DispatchDelayGuardMS < 0 || s.DispatchDelayGuardMS > maxMillis ||
		s.UrgentSlackMS < 0 || s.UrgentSlackMS > maxMillis || !(s.EmergencyRatio >= 0 && s.EmergencyRatio < 1) ||
		s.EmergencyCredit < 0 || s.EmergencyCredit > s.EmergencyCreditLimit || s.NormalDispatchCount < 0 {
		return Selection{}, errors.New("invalid scheduling time or emergency policy")
	}
	result := Selection{Expired: q.advance(r.Now)}
	if len(r.Executors) == 0 {
		return result, nil
	}
	guarded := r.Now.Add(time.Duration(s.DispatchDelayGuardMS) * time.Millisecond)
	urgentBefore := guarded.Add(time.Duration(s.UrgentSlackMS) * time.Millisecond)
	canJump := s.EmergencyCredit > 0 && s.EmergencyRatio > 0
	full := canJump && s.EmergencyCredit == s.EmergencyCreditLimit
	// 同版本任务具有相同的节点要求。只在本轮缓存，不跨心跳或占位复用。
	nodes := make(map[string]nodeChoice)
	accept := func(e *entry) bool {
		if !r.fits(e, q.policy.Types[e.kind].ResourcePoolIDs, &result) {
			return false
		}
		node, ok := nodes[e.kind]
		if !ok {
			node = q.policy.bestNode(r, e.kind)
			nodes[e.kind] = node
		}
		return node.id != ""
	}
	var chosen, earliest *entry
	var tier Tier
	for id, g := range q.groups {
		state, ok := r.Groups[id]
		if !ok || state.ID != id || !state.available() {
			continue
		}
		normal, timed, layer := g.candidates(r.Now, guarded, urgentBefore, time.Duration(state.AgingAfterMS)*time.Millisecond, full, accept)
		if normal != nil && (chosen == nil || lessProgress(state, r.Groups[chosen.group])) {
			chosen = normal
			tier = layer
		}
		if timed != nil && (earliest == nil || before(byLatest, timed, earliest)) {
			earliest = timed
		}
	}
	if chosen == nil {
		return result, nil
	}
	jump := canJump && earliest != nil && earliest.group != chosen.group && (full || earliest.latest.Before(urgentBefore))
	if jump {
		chosen = earliest
		tier = TierUrgent
		if !chosen.latest.Before(urgentBefore) {
			tier = TierNormal
			if r.Now.Sub(chosen.ready) >= time.Duration(r.Groups[chosen.group].AgingAfterMS)*time.Millisecond {
				tier = TierAging
			}
		}
	}
	node := nodes[chosen.kind]
	result.Choice = &Choice{
		TaskID:     chosen.id,
		GroupID:    chosen.group,
		ExecutorID: node.id,
		Load:       node.load,
		Effective: Estimate{
			DurationMS: chosen.cost.DurationMS,
			Usage:      maps.Clone(chosen.cost.Usage),
		},
		Tier:      tier,
		Jump:      jump,
		NextState: afterDispatch(s, jump),
	}
	if !chosen.latest.IsZero() {
		result.Choice.Slack = new(chosen.latest.Sub(guarded))
	}
	return result, nil
}
