package executor

import (
	"context"
	"math"
	"runtime"
	"sync"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/mem"
	gnet "github.com/shirou/gopsutil/v4/net"
)

// Monitor 对同一台机器的连续读数做差。进程重启后重置采样窗口及代次。
type Monitor struct {
	mu            sync.Mutex
	id, process   string
	slots, rx, tx int64
	sequence      int64
	last          counters
}

type counters struct {
	at                           time.Time
	total, busy                  float64
	memory, used, received, sent uint64
	valid                        bool
}

func readCounters(ctx context.Context) counters {
	c, ce := cpu.TimesWithContext(ctx, false)
	m, me := mem.VirtualMemoryWithContext(ctx)
	n, ne := gnet.IOCountersWithContext(ctx, false)
	v := counters{at: time.Now()}
	if ce != nil || me != nil || ne != nil || len(c) != 1 || m == nil || len(n) != 1 {
		return v
	}
	// Linux 的 guest 时间包含在 user/nice 中，不能重复计费。
	v.total = c[0].User + c[0].System + c[0].Nice + c[0].Idle + c[0].Iowait + c[0].Irq + c[0].Softirq + c[0].Steal
	v.busy = v.total - c[0].Idle - c[0].Iowait
	v.memory, v.used = m.Total, m.Used
	v.received, v.sent = n[0].BytesRecv, n[0].BytesSent
	v.valid = true
	return v
}

func NewMonitor(ctx context.Context, id string, slots int, rx, tx int64) *Monitor {
	return &Monitor{id: id, process: uuid.NewString(), slots: int64(slots), rx: rx, tx: tx, last: readCounters(ctx)}
}

// Snapshot 仅在采样完整时允许派发。缺测或计数器重置不会被解释成空闲。
func (m *Monitor) Snapshot(ctx context.Context, active int) api.ExecutorSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.sample(readCounters(ctx), active)
}

func (m *Monitor) sample(v counters, active int) api.ExecutorSnapshot {
	prev := m.last
	m.last = v
	m.sequence++
	window := v.at.Sub(prev.at)
	cores := int64(runtime.NumCPU()) * 1000
	h := api.ExecutorSnapshot{ExecutorID: m.id, SessionID: m.process, Sequence: m.sequence,
		State: api.ExecutorUnhealthy, SampledAt: v.at.UTC(), SampleWindowMS: max(1, window.Milliseconds()), Running: active,
		Capacity: api.ExecutorResources{Slots: new(m.slots), RxBytesPerSec: new(m.rx), TxBytesPerSec: new(m.tx), CPUMillis: &cores},
		Used:     api.ExecutorResources{Slots: new(int64(active))}}
	if !v.valid || !prev.valid || window < time.Millisecond || v.total <= prev.total || v.busy < prev.busy ||
		v.received < prev.received || v.sent < prev.sent || v.memory == 0 || v.memory > math.MaxInt64 || v.used > v.memory {
		return h
	}
	pressure := (v.busy - prev.busy) / (v.total - prev.total)
	rx := float64(v.received-prev.received) / window.Seconds()
	tx := float64(v.sent-prev.sent) / window.Seconds()
	if math.IsNaN(pressure) || math.IsInf(pressure, 0) || rx >= math.MaxInt64 || tx >= math.MaxInt64 {
		return h
	}
	h.Capacity.MemoryBytes = new(int64(v.memory))
	h.Used.MemoryBytes = new(int64(v.used))
	h.Used.CPUMillis = new(int64(math.Round(min(1.0, pressure) * float64(cores))))
	h.Used.RxBytesPerSec = new(int64(rx))
	h.Used.TxBytesPerSec = new(int64(tx))
	h.State = api.ExecutorReady
	if int64(active) >= m.slots {
		h.State = api.ExecutorBusy
	}
	return h
}
