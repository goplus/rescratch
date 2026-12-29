package postgres

import (
	"context"
	"database/sql"
	"fmt"
	"log/slog"
	"strings"
	"sync/atomic"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

// Timings 使用单独的写入循环。队列已满时丢弃观测，避免拖慢领取和回执应用。
type Timings struct {
	queue   chan timingRow
	stopped chan struct{}
	dropped atomic.Uint64
}

type timingRow struct {
	started  time.Time
	stage    d.Stage
	group    d.Group
	duration time.Duration
	failed   bool
	lock     *LockTiming
}

func NewTimings(db *sql.DB) *Timings {
	t := &Timings{queue: make(chan timingRow, 4096), stopped: make(chan struct{})}
	go t.write(db)
	return t
}

// Close 在全部生产者退出后调用，等待最后一批写入完成。
func (t *Timings) Close() {
	close(t.queue)
	<-t.stopped
}

func (t *Timings) record(r timingRow) {
	select {
	case t.queue <- r:
	default:
		t.dropped.Add(1)
	}
}

func (t *Timings) RecordStage(s d.StageTiming) {
	t.record(timingRow{started: s.Started, stage: s.Stage, group: s.Group, duration: s.Duration, failed: s.Err != nil})
}

func (t *Timings) RecordLockTiming(l LockTiming) {
	elapsed := l.ConnectionWait + l.LockWait + l.HoldTime
	t.record(timingRow{started: time.Now().Add(-elapsed), stage: "database_lock", duration: elapsed, lock: &l})
}

func (t *Timings) write(db *sql.DB) {
	defer close(t.stopped)
	tick := time.NewTicker(time.Second)
	defer tick.Stop()
	batch := make([]timingRow, 0, 128)
	for {
		select {
		case r, ok := <-t.queue:
			if ok {
				batch = append(batch, r)
				if len(batch) < cap(batch) {
					continue
				}
			}
			if !ok {
				t.flush(db, batch)
				return
			}
		case <-tick.C:
		}
		t.flush(db, batch)
		batch = batch[:0]
	}
}

func (t *Timings) flush(db *sql.DB, batch []timingRow) {
	if len(batch) > 0 {
		var sqlText strings.Builder
		sqlText.WriteString("INSERT INTO discovery.task_timings(started_at,stage,group_name,duration_ms,failed,connection_wait_ms,lock_wait_ms,lock_hold_ms) VALUES ")
		args := make([]any, 0, len(batch)*8)
		for _, r := range batch {
			i := len(args)
			if i != 0 {
				sqlText.WriteByte(',')
			}
			fmt.Fprintf(&sqlText, "($%d,$%d,$%d,$%d,$%d,$%d,$%d,$%d)", i+1, i+2, i+3, i+4, i+5, i+6, i+7, i+8)
			args = append(args, r.started, r.stage, r.group, r.duration.Milliseconds(), r.failed)
			if l := r.lock; l != nil {
				args = append(args, l.ConnectionWait.Milliseconds(), l.LockWait.Milliseconds(), l.HoldTime.Milliseconds())
			} else {
				args = append(args, nil, nil, nil)
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		defer cancel()
		if _, err := db.ExecContext(ctx, sqlText.String(), args...); err != nil {
			t.dropped.Add(uint64(len(batch)))
			slog.Warn("写入 Discovery 耗时失败", "error", err)
		}
	}
	if lost := t.dropped.Swap(0); lost != 0 {
		slog.Warn("Discovery 耗时记录丢弃", "count", lost)
	}
}
