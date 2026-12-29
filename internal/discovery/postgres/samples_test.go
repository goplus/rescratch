package postgres_test

import (
	"context"
	"os"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

func TestUnconfirmedCollectionSample(t *testing.T) {
	s, e, now := archiveChecks(t, 2)
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return nil, nil }
	ctx := t.Context()
	steps(t, e, now)
	ids, err := s.MissingReceipts(ctx, now, nil, 2)
	if err != nil || len(ids) != 1 {
		t.Fatal(ids, err)
	}
	event := d.InboxEvent{ID: "unknown", TaskID: ids[0].TaskID, TaskStatus: d.TaskFailed, Facts: d.EventFacts{Version: 1, OccurredAt: now}}
	cursor, err := s.Cursor(ctx, e.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Receive(ctx, cursor, d.EventPage{Events: []d.InboxEvent{event}}, now); err != nil {
		t.Fatal(err)
	}
	if err = s.ApplyCollection(ctx, event, nil, now); err != nil {
		t.Fatal(err)
	}
	check := func(stage string) {
		t.Helper()
		var unknown bool
		if err := s.DB.QueryRow("SELECT succeeded IS NULL FROM discovery.collection_facts WHERE task_id=$1", ids[0].TaskID).Scan(&unknown); err != nil || !unknown {
			t.Errorf("%s unknown=%v: %v", stage, unknown, err)
		}
	}
	check("apply")
	// 在独立测试库保留原单和回执，重新执行 043 验证升级路径。
	execCheck(t, s, `DROP TABLE discovery.collection_facts,discovery.usage_samples,discovery.task_timings;
 ALTER TABLE discovery.inbox DROP COLUMN apply_failures,DROP COLUMN last_apply_error,DROP COLUMN dead_lettered_at`)
	sql, err := os.ReadFile("../../../migrations/043_discovery_estimate_samples.sql")
	if err != nil {
		t.Fatal(err)
	}
	execCheck(t, s, string(sql))
	check("backfill")
	sub, _, err := s.ClaimCollection(ctx, d.GroupArchive, now.Add(time.Second), e.Settings.Collection, e.Defaults)
	if err != nil || sub == nil {
		t.Fatal(sub, err)
	}
	in := sub.Estimate.Inputs.(d.CollectionInputs)
	if in.Total != 0 || in.Confirmed != 0 {
		t.Fatalf("unconfirmed counted: total=%d confirmed=%d", in.Total, in.Confirmed)
	}
}

func TestTimingCleanupResumes(t *testing.T) {
	s, _, _ := setup(t, 1)
	execCheck(t, s, `INSERT INTO discovery.task_timings(recorded_at,stage,duration_ms)
 SELECT $1::timestamptz - i * interval '1 second','submit',1 FROM generate_series(0,1001) i`, clock)
	if more, err := s.PruneTimings(t.Context(), clock); err != nil || !more {
		t.Fatal(more, err)
	}
	check := func(want int) {
		t.Helper()
		var expired, kept int
		if err := s.DB.QueryRow("SELECT count(*) FILTER(WHERE recorded_at<$1),count(*) FILTER(WHERE recorded_at>=$1) FROM discovery.task_timings", clock).Scan(&expired, &kept); err != nil || expired != want || kept != 1 {
			t.Fatalf("expired=%d kept=%d err=%v", expired, kept, err)
		}
	}
	check(1)
	// 锁住剩下的一条，让第二批在数据库内超时，第一批应已提交。
	tx, err := s.DB.BeginTx(t.Context(), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	if _, err = tx.Exec("SELECT timing_id FROM discovery.task_timings WHERE recorded_at<$1 FOR UPDATE", clock); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
	defer cancel()
	if _, err := s.PruneTimings(ctx, clock); err == nil || ctx.Err() != context.DeadlineExceeded {
		t.Fatalf("expected timeout, got %v (%v)", err, ctx.Err())
	}
	if err = tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	check(1)
	if more, err := s.PruneTimings(t.Context(), clock); err != nil || more {
		t.Fatal(more, err)
	}
	check(0)
}
