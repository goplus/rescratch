package postgres

import (
	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/testpostgres"
	"testing"
	"time"
)

func TestTimingBatch(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	recorder := NewTimings(db)
	for range 129 {
		recorder.RecordStage(d.StageTiming{Started: time.Now(), Stage: d.StageEstimate, Group: d.GroupRepair, Duration: 4 * time.Millisecond})
	}
	recorder.RecordLockTiming(LockTiming{ConnectionWait: time.Millisecond, LockWait: 2 * time.Millisecond, HoldTime: 3 * time.Millisecond})
	recorder.Close()
	var stages, locks int
	err := db.QueryRow("SELECT count(*) FILTER(WHERE stage='estimate' AND duration_ms=4), count(*) FILTER(WHERE stage='database_lock' AND connection_wait_ms=1 AND lock_wait_ms=2 AND lock_hold_ms=3) FROM discovery.task_timings").Scan(&stages, &locks)
	if err != nil || stages != 129 || locks != 1 {
		t.Fatal(stages, locks, err)
	}
	full := &Timings{queue: make(chan timingRow, 1)}
	full.record(timingRow{})
	full.record(timingRow{})
	if full.dropped.Load() != 1 {
		t.Fatal("missing overflow count")
	}
}
