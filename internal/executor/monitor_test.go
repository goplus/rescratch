package executor

import (
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func TestMonitor(t *testing.T) {
	m := NewMonitor(t.Context(), "node", 2, 100, 200)
	real := m.Snapshot(t.Context(), 0)
	if real.SessionID == "" || real.ExecutorID != "node" || real.Sequence != 1 || *real.Capacity.Slots != 2 {
		t.Fatal(real)
	}
	v := counters{at: time.Now(), valid: true, total: 2, busy: 1, memory: 1024, used: 256}
	m.last = v
	next := func(occupied int) api.ExecutorSnapshot {
		v.at = v.at.Add(2 * time.Second)
		v.total += 4
		v.busy++
		v.received += 20
		v.sent += 8
		return m.sample(v, occupied)
	}
	r := next(1)
	if !r.Used.Complete() || r.State != api.ExecutorReady || *r.Used.CPUMillis != *r.Capacity.CPUMillis/4 || *r.Used.RxBytesPerSec != 10 || *r.Used.TxBytesPerSec != 4 || r.SampleWindowMS != 2000 || r.SessionID != real.SessionID {
		t.Fatal(r)
	}
	if next(2).State != api.ExecutorBusy {
		t.Fatal("执行位已满")
	}
	v.received = 0
	if h := next(0); h.State != api.ExecutorUnhealthy || h.Used.Complete() {
		t.Fatal("计数器重置却仍可接单")
	}
	v.valid = false
	if next(0).State != api.ExecutorUnhealthy {
		t.Fatal("缺测应停止接单")
	}
	v.valid = true
	if next(0).State != api.ExecutorUnhealthy || next(0).State != api.ExecutorReady {
		t.Fatal("重新采集两次后才可调度")
	}
}
