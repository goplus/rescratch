package executor

import (
	"context"
	"database/sql"
	"encoding/json"
	"math"
	"net"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/shirou/gopsutil/v4/cpu"
	"github.com/shirou/gopsutil/v4/disk"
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
	stats         func() sql.DBStats
	waits         int64
}

type counters struct {
	at                           time.Time
	total, busy                  float64
	memory, used, received, sent uint64
	loopRX, loopTX               uint64
	valid                        bool
}

func readCounters(ctx context.Context) counters {
	c, ce := cpu.TimesWithContext(ctx, false)
	m, me := mem.VirtualMemoryWithContext(ctx)
	n, ne := gnet.IOCountersWithContext(ctx, true)
	interfaces, ie := net.Interfaces()
	v := counters{at: time.Now()}
	if ce != nil || me != nil || ne != nil || len(c) != 1 || m == nil || len(n) == 0 || ie != nil {
		return v
	}
	// Linux 的 guest 时间包含在 user/nice 中，不能重复计费。
	v.total = c[0].User + c[0].System + c[0].Nice + c[0].Idle + c[0].Iowait + c[0].Irq + c[0].Softirq + c[0].Steal
	v.busy = v.total - c[0].Idle - c[0].Iowait
	v.memory, v.used = m.Total, m.Used
	loop := map[string]bool{}
	for _, i := range interfaces {
		loop[i.Name] = i.Flags&net.FlagLoopback != 0
	}
	for _, nic := range n {
		if loop[nic.Name] {
			v.loopRX += nic.BytesRecv
			v.loopTX += nic.BytesSent
			continue
		}
		v.received += nic.BytesRecv
		v.sent += nic.BytesSent
	}
	v.valid = true
	return v
}

func NewMonitor(ctx context.Context, id string, slots int, rx, tx int64) *Monitor {
	return &Monitor{id: id, process: uuid.NewString(), slots: int64(slots), rx: rx, tx: tx, last: readCounters(ctx)}
}

// WithDatabase 在启动前绑定本进程的连接池统计。
func (m *Monitor) WithDatabase(db *sql.DB) *Monitor {
	m.stats = db.Stats
	m.waits = db.Stats().WaitCount
	return m
}

// Snapshot 仅在采样完整时允许派发。缺测或计数器重置不会被解释成空闲。
func (m *Monitor) Snapshot(ctx context.Context, active int) api.ExecutorSnapshot {
	m.mu.Lock()
	defer m.mu.Unlock()
	h := m.sample(readCounters(ctx), active)
	if d, err := disk.UsageWithContext(ctx, os.TempDir()); err == nil {
		h.TempDiskUsedPercent = d.UsedPercent
	}
	if m.stats != nil {
		stats := m.stats()
		h.DatabasePressure = stats.MaxOpenConnections > 0 && stats.InUse >= stats.MaxOpenConnections && stats.WaitCount > m.waits
		m.waits = stats.WaitCount
	}
	return h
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
	if v.loopRX >= prev.loopRX && v.loopTX >= prev.loopTX {
		h.Metrics, _ = json.Marshal(map[string]float64{"loopback_rx_bytes_per_sec": float64(v.loopRX-prev.loopRX) / window.Seconds(), "loopback_tx_bytes_per_sec": float64(v.loopTX-prev.loopTX) / window.Seconds()})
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
