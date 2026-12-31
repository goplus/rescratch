package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	p "github.com/goplus/rescratch/internal/discovery/postgres"
)

func scanResponse(w *d.ScanWindow, count int) d.ScanAdmission {
	a := d.ScanAdmission{Group: w.Group(), AcceptedCount: count}
	for i, id := range w.IDs {
		r := d.ScanReply{Key: w.Key(id), Status: "not_attempted"}
		if i < count {
			r.Status = "accepted"
			r.Task = d.TaskID(fmt.Sprint(id))
		}
		if i == count {
			r.Status = "rejected"
			r.Code = "QUEUE_FULL"
			a.RetryAfter = time.Second
		}
		a.Items = append(a.Items, r)
	}
	return a
}

func TestScanPrefixRecovery(t *testing.T) {
	ctx := t.Context()
	s, _, _ := setupRange(t, d.IDRange{Low: 98, High: 101})
	insert := func(id int) {
		t.Helper()
		if _, err := s.DB.Exec(`INSERT INTO discovery.project_state(project_id,mode,phase,interval_level,next_check_at)
 VALUES($1,'refresh','waiting',2,now())`, id); err != nil {
			t.Fatal(err)
		}
	}
	insert(99)
	freeze := func(now time.Time, limit int, ids ...d.ProjectID) *d.ScanWindow {
		t.Helper()
		w, progress, err := s.FreezeScan(ctx, now, limit, time.Minute, nil)
		if err != nil || !progress || w == nil || !slices.Equal(w.IDs, ids) {
			t.Fatal(w, progress, err)
		}
		return w
	}
	w := freeze(clock, 4, 101, 100, 98)
	if w.Key(101) != "scratch/scan/1/1/101" {
		t.Fatal(w)
	}
	covered := func(round int64, id d.ProjectID, want bool) {
		t.Helper()
		ok, err := s.ScanCovered(ctx, w.Range, round, id)
		if err != nil || ok != want {
			t.Fatal(round, id, ok, err)
		}
	}
	covered(1, 101, false)
	// 模拟提交后丢失响应，重启时排除集合和配置均已改变。
	insert(100)
	s = &p.Store{DB: s.DB}
	now := clock.Add(time.Minute)
	replay := freeze(now, 1, 101, 100, 98)
	if !replay.EligibleAt.Equal(w.EligibleAt) {
		t.Fatal(replay)
	}
	if err := s.CommitScan(ctx, *w, scanResponse(w, 3), now); !errors.Is(err, d.ErrStaleCandidate) {
		t.Fatal(err)
	}
	a := scanResponse(replay, 1)
	a.Items[0].Status = "reused"
	if err := s.CommitScan(ctx, *replay, a, now); err != nil {
		t.Fatal(err)
	}
	covered(1, 101, true)
	covered(1, 100, false)
	if _, ok, err := s.FreezeScan(ctx, now, 4, time.Minute, nil); ok || err != nil {
		t.Fatal(ok, err)
	}
	now = now.Add(time.Second)
	tail := freeze(now, 4, 100, 98)
	if err := s.CommitScan(ctx, *tail, scanResponse(tail, 0), now); err != nil {
		t.Fatal(err)
	}
	covered(1, 100, false)
	now = now.Add(time.Second)
	tail = freeze(now, 4, 100, 98)
	if err := s.CommitScan(ctx, *tail, scanResponse(tail, 2), now); err != nil {
		t.Fatal(err)
	}
	covered(1, 98, true)
	covered(1, 97, false)
	covered(2, 98, false)
	var next, n int
	if err := s.DB.QueryRow(`SELECT next_id,(SELECT count(*) FROM discovery.project_state) FROM discovery.scan_ranges WHERE pending_window IS NULL`).Scan(&next, &n); err != nil || next != 97 || n != 2 {
		t.Fatal(next, n, err)
	}
	if _, err := s.DB.Exec("UPDATE discovery.scan_ranges SET next_scan_at=$1", now); err != nil {
		t.Fatal(err)
	}
	again := freeze(now, 4, 101, 98)
	if again.Round != 2 || again.Group() != d.GroupRescan {
		t.Fatal(again)
	}
	covered(1, 98, true)
	covered(2, 101, false)
}

func TestScanAllExcluded(t *testing.T) {
	s, _, _ := setup(t, 2)
	if _, err := s.DB.Exec(`INSERT INTO discovery.project_state(project_id,mode,phase) VALUES(1,'rescan','review'),(2,'discovery','accepted')`); err != nil {
		t.Fatal(err)
	}
	for _, want := range []bool{true, false} {
		w, progress, err := s.FreezeScan(t.Context(), clock, 2, time.Minute, nil)
		if w != nil || progress != want || err != nil {
			t.Fatal(w, progress, err)
		}
	}
}

func TestScanSubmitLostResponse(t *testing.T) {
	s, _, _ := setup(t, 3)
	now := clock
	var original d.ScanWindow
	calls := 0
	step := func() (bool, error) {
		return d.SubmitScanStep(t.Context(), s, func(ctx context.Context, w d.ScanWindow) (d.ScanAdmission, error) {
			calls++
			if calls == 1 {
				original = w
				return d.ScanAdmission{}, context.DeadlineExceeded
			}
			if !slices.Equal(w.IDs, original.IDs) || !w.EligibleAt.Equal(original.EligibleAt) || w.Key(3) != original.Key(3) {
				t.Fatal(w)
			}
			a := scanResponse(&w, 3)
			for i := range a.Items {
				a.Items[i].Status = "reused"
			}
			return a, nil
		}, 3, time.Minute, func() time.Time { return now }, nil)
	}
	if _, err := step(); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal(err)
	}
	if ok, err := step(); ok || err != nil || calls != 1 {
		t.Fatal(ok, err, calls)
	}
	now = clock.Add(time.Minute)
	if ok, err := step(); !ok || err != nil || calls != 2 {
		t.Fatal(ok, err, calls)
	}
	if ok, err := step(); ok || err != nil || calls != 2 {
		t.Fatal(ok, err, calls)
	}
}

func TestScanRejectedItemWaitsForReview(t *testing.T) {
	s, _, _ := setup(t, 3)
	ok, err := d.SubmitScanStep(t.Context(), s, func(ctx context.Context, w d.ScanWindow) (d.ScanAdmission, error) {
		a := scanResponse(&w, 1)
		a.Items[1].Code = "INPUT_CONFLICT"
		return a, nil
	}, 3, time.Minute, func() time.Time { return clock }, nil)
	if !ok || err == nil {
		t.Fatal(ok, err)
	}
	var next int
	if err := s.DB.QueryRow("SELECT next_id FROM discovery.scan_ranges WHERE pending_window IS NOT NULL AND EXISTS (SELECT FROM discovery.project_state WHERE phase='review' AND project_id=2)").Scan(&next); err != nil || next != 1 {
		t.Fatal(next, err)
	}
	if w, ok, err := s.FreezeScan(t.Context(), clock.Add(24*time.Hour), 3, time.Minute, nil); !ok || err != nil || !slices.Equal(w.IDs, []d.ProjectID{1}) {
		t.Fatal(ok, err)
	}
}
