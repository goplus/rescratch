package scheduler

import (
	"errors"
	"math"
	"slices"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// PhysicalMetrics 是参与平滑的机器负载维度数，执行位使用即时计数。
const PhysicalMetrics = 4

type ExecutorState struct {
	Pending       Bandwidth                 // 未被完整采样窗口覆盖的派发预留
	Executor                                // 注册信息和最新有效快照
	Smoothed      *[PhysicalMetrics]float64 // CPU、内存、入站和出站占用率的平滑值，仅参与排序
	Occupied      int                       // Core 已占位、未结算的尝试数，包含派发结果未知的尝试
	CooldownUntil time.Time                 // 节点恢复接单的最早时刻
}

type LoadWeights struct {
	CPU    float64 // CPU 基础权重
	Memory float64 // 内存基础权重
	RX     float64 // 入站带宽基础权重
	TX     float64 // 出站带宽基础权重
	Slots  float64 // 执行位基础权重
}

func (w LoadWeights) values() [5]float64 { return [5]float64{w.CPU, w.Memory, w.RX, w.TX, w.Slots} }

func (w *LoadWeights) normalize() error {
	if *w == (LoadWeights{}) {
		*w = LoadWeights{
			CPU:    1,
			Memory: 1,
			RX:     1,
			TX:     1,
			Slots:  1,
		}
	}
	for _, v := range w.values() {
		if !(v > 0) || v > math.MaxFloat64/5 {
			return errors.New("invalid executor load weight")
		}
	}
	return nil
}

type nodeChoice struct {
	budget *linkBudget
	id     string  // 可接单的节点
	load   float64 // 主导压力占六成，其余资源的加权均值占四成
}

func (p Policy) bestNode(r Round, kind string) nodeChoice {
	var best nodeChoice
	for i := range r.Executors {
		e := &r.Executors[i]
		if !slices.Contains(e.TaskTypes, kind) {
			continue
		}
		compatible := true
		for _, pool := range p.Types[kind].ResourcePoolIDs {
			if !slices.Contains(e.ResourcePoolIDs, pool) {
				compatible = false
				break
			}
		}
		if !compatible {
			continue
		}
		load, ok := p.nodeLoad(r.Now, e)
		if ok && (best.id == "" || load < best.load || (load == best.load && e.ID < best.id)) {
			best = nodeChoice{id: e.ID, load: load}
			if p.BandwidthMode == "enforce" {
				best.budget = newLinkBudget(e)
			}
		}
	}
	return best
}

func (p Policy) nodeLoad(now time.Time, e *ExecutorState) (float64, bool) {
	s := e.LatestSnapshot
	if !e.Enabled || e.ID == "" || e.CooldownUntil.After(now) || e.LastHeartbeatAt == nil || s == nil ||
		s.ExecutorID != e.ID || s.State != api.ExecutorReady || e.SessionID == nil || *e.SessionID == "" || *e.SessionID != s.SessionID ||
		e.LastHeartbeatAt.After(now) || now.Sub(*e.LastHeartbeatAt) > p.HeartbeatTTL ||
		s.SampledAt.After(now) || now.Sub(s.SampledAt) > p.HeartbeatTTL || s.SampleWindowMS <= 0 {
		return 0, false
	}
	if p.BandwidthMode == "enforce" && (s.TempDiskUsedPercent >= 95 || s.DatabasePressure) {
		return 0, false
	}
	c, u := s.Capacity, s.Used
	if !c.Complete() || !u.Complete() || !c.Valid(true) || !u.Valid(false) {
		return 0, false
	}
	slots := min(int64(e.MaxConcurrency), *c.Slots)
	if e.Occupied < 0 || int64(e.Occupied) >= slots {
		return 0, false
	}
	// 心跳 Used.Slots 只用于对账，避免将同一个在途任务重复计算。
	limits := [...]int64{*c.CPUMillis, *c.MemoryBytes, *c.RxBytesPerSec, *c.TxBytesPerSec, slots}
	used := [...]int64{*u.CPUMillis, *u.MemoryBytes, *u.RxBytesPerSec, *u.TxBytesPerSec, int64(e.Occupied)}
	var pressure [5]float64
	peak := 0
	for i, n := range used {
		ratio := float64(n) / float64(limits[i])
		if p.BandwidthMode == "enforce" && i < 2 && ratio >= 0.95 {
			return 0, false
		}
		if i < len(used)-1 && p.MaxPressure > 0 && ratio > p.MaxPressure {
			return 0, false
		}
		if i < PhysicalMetrics && e.Smoothed != nil {
			ratio = e.Smoothed[i]
		}
		pressure[i] = min(1, ratio)
		if pressure[i] > pressure[peak] {
			peak = i
		}
	}
	var sum, total float64
	for i, w := range p.Weights.values() {
		if i != peak {
			sum += pressure[i] * w
			total += w
		}
	}
	return 0.6*pressure[peak] + 0.4*(sum/total), true
}
