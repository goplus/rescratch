package scheduler

import (
	"fmt"
	"math"
	"testing"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

func TestDirectionalAdmission(t *testing.T) {
	p := policyExample()
	p.BandwidthMode = "enforce"
	r := roundExample()
	const mb = 1000000
	h := r.Executors[0].LatestSnapshot
	*h.Capacity.RxBytesPerSec = 30 * mb
	*h.Used.RxBytesPerSec = 15 * mb
	task := func(id string, v, rx, tx int64) Task {
		a := queued(id, "a", v)
		a.Spec.EstimatedDurationMS = new(int64(1000))
		a.Spec.EstimatedUsage = api.ResourceVector{api.DownloadBytes: rx, api.UploadBytes: tx}
		return a
	}
	a, b, c := task("A", 30, 20*mb, 0), task("B", 20, 8*mb, 0), task("C", 10, mb/10, 0)
	q := queueFor(t, p, a, b, c)
	for _, id := range []string{"B", "C"} {
		pick := choose(t, q, r, id)
		r.Executors[0].Pending.Reserve(pick.Effective.Demand())
		q.Remove(id)
	}
	if free := newLinkBudget(&r.Executors[0]).free.RX; free != 6900000 {
		t.Fatal(free)
	}
	choose(t, q, r, "")
	r.Now = epoch.Add(time.Minute)
	enqueue(t, q, task("small", 40, 1, 0), Forecast{})
	enqueue(t, q, task("upload", 1, 0, 1), Forecast{})
	for i := 0; i < 5; i++ {
		small := task(fmt.Sprintf("new-%d", i), 1000, 1, 0)
		small.CreatedAt = r.Now
		enqueue(t, q, small, Forecast{})
		choose(t, q, r, "upload")
	}
	q.Remove("upload")
	choose(t, q, r, "")
	*h.Used.RxBytesPerSec = 0
	*h.Used.TxBytesPerSec = 101
	choose(t, q, r, "A")
	q.Remove("A")
	enqueue(t, q, task("huge", 10000, 31*mb, 0), Forecast{})
	got, err := q.Next(r)
	if err != nil || got.Oversize != "huge" || got.Choice == nil || got.Choice.TaskID != "small" {
		t.Fatal(got, err)
	}
	p.BandwidthMode = "observe"
	q = queueFor(t, p, a, b)
	r.Now = epoch
	*h.Used.RxBytesPerSec = 15 * mb
	r.Executors[0].Pending = Bandwidth{}
	choose(t, q, r, "A")
	s, err := q.Suggest(r)
	if err != nil || s.Choice == nil || s.Choice.TaskID != "B" {
		t.Fatal(s, err)
	}
	choose(t, q, r, "A")
}

func TestDemandCeiling(t *testing.T) {
	if perSecond(math.MaxInt64, 1) != math.MaxInt64 || perSecond(1, 2000) != 1 || perSecond(math.MaxInt64, 2000) != 1<<62 {
		t.Fatal("bad rate")
	}
}

func TestHostPressure(t *testing.T) {
	p := policyExample()
	p.BandwidthMode = "enforce"
	q := queueFor(t, p, queued("x", "a", 10))
	r := roundExample()
	h := r.Executors[0].LatestSnapshot
	h.DatabasePressure = true
	choose(t, q, r, "")
	h.DatabasePressure = false
	h.TempDiskUsedPercent = 95
	choose(t, q, r, "")
	h.TempDiskUsedPercent = 90
	choose(t, q, r, "x")
}
