package postgres_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
)

const day = 24 * time.Hour

func outstanding(t *testing.T, core *fakeCore, group d.Group) d.TaskSpec {
	t.Helper()
	var task d.TaskSpec
	for key, s := range core.tasks {
		if s.Group == group && core.items[d.TaskID(key)] == nil {
			if task.WorkKey != "" {
				t.Fatalf("two outstanding %s tasks", group)
			}
			task = s
		}
	}
	if task.WorkKey == "" {
		t.Fatalf("no outstanding %s task", group)
	}
	return task
}

func observed(id d.ProjectID, at time.Time, n d.Count) d.MetadataResult {
	item := saved(id, at)
	item.Snapshot = &d.Observation{
		ObservationID: at.Unix(),
		ObservedAt:    at,
		Metrics: d.Metrics{
			Views:     &n,
			Loves:     &n,
			Favorites: &n,
		},
	}
	item.SharedAt = ptr(clock.Add(-day))
	return item
}

func finish(core *fakeCore, task d.TaskSpec, at time.Time, items ...d.MetadataResult) {
	complete(core, task.WorkKey, items)
	core.events[len(core.events)-1].Facts.OccurredAt = at
}

func TestRefreshRescanRecovery(t *testing.T) {
	store, core, e := setup(t, 1)
	e.Settings.Refresh = .2
	e.Settings.Rescan = .01
	steps(t, e, clock)
	indexed := saved(1, clock)
	indexed.Snapshot = nil
	finish(core, outstanding(t, core, d.GroupDiscovery), clock, indexed)
	steps(t, e, clock.Add(time.Second))
	var indexOnly bool
	if err := store.DB.QueryRow("SELECT last_success_at IS NULL AND applied_ref IS NULL AND observed_ref IS NOT NULL AND next_check_at IS NOT NULL FROM discovery.targets").Scan(&indexOnly); err != nil || !indexOnly {
		t.Fatal("index-only result advanced saved snapshot", err)
	}
	first := outstanding(t, core, d.GroupRefresh)
	if first.ExpectedValue != 200 {
		t.Fatal(first.ExpectedValue)
	}
	at := clock.Add(time.Minute)
	finish(core, first, at, observed(1, at, 10))
	steps(t, e, at)
	for i := 1; i <= 2; i++ {
		now := at.Add(time.Duration(i) * day)
		steps(t, e, now)
		item := observed(1, now, 15)
		item.Changed = ptr(i == 1)
		finish(core, outstanding(t, core, d.GroupRefresh), now, item)
		steps(t, e, now.Add(time.Second))
	}
	now := at.Add(3 * day)
	steps(t, e, now)
	refresh := outstanding(t, core, d.GroupRefresh)
	if refresh.ExpectedValue != 500 {
		t.Fatal(refresh.ExpectedValue)
	}
	inaccessible := func(at time.Time) d.MetadataResult {
		return d.MetadataResult{
			ProjectID:  1,
			Outcome:    d.OutcomeInaccessible,
			ObservedAt: &at,
		}
	}
	finish(core, refresh, now, inaccessible(now))
	steps(t, e, now.Add(7*day-time.Second))
	if len(core.tasks) != 5 {
		t.Fatal(len(core.tasks))
	}
	now = now.Add(7 * day)
	steps(t, e, now)
	rescan := outstanding(t, core, d.GroupRescan)
	if rescan.ExpectedValue != 10 {
		t.Fatal(rescan.ExpectedValue)
	}
	finish(core, rescan, now, d.MetadataResult{
		ProjectID: 1,
		Outcome:   d.OutcomeUnknown,
	})
	now = now.Add(24 * day)
	steps(t, e, now)
	retry := outstanding(t, core, d.GroupRescan)
	sub, err := store.SubmissionForTask(t.Context(), d.TaskID(retry.WorkKey))
	if err != nil || sub == nil {
		t.Fatal(err)
	}
	in := sub.Estimate.Inputs.(d.ScanEstimateInputs)
	if in.Follow.Band != 1 || in.RetryRound != 1 {
		t.Fatal(in)
	}
	finish(core, retry, now, inaccessible(now))
	steps(t, e, now)
	var round int
	var due, since time.Time
	if err := store.DB.QueryRow("SELECT rescan_round,next_check_at,inaccessible_since FROM discovery.pending_ids").Scan(&round, &due, &since); err != nil || round != 1 || !due.Equal(now.Add(30*day)) || !since.Equal(at.Add(3*day)) {
		t.Fatal(round, due, since, err)
	}
	steps(t, e, due)
	recovered := outstanding(t, core, d.GroupRescan)
	if recovered.ExpectedValue != 0 {
		t.Fatal("measured zero lost", recovered.ExpectedValue)
	}
	finish(core, recovered, due, observed(1, due, 42))
	steps(t, e, due)
	var pending int
	if err = store.DB.QueryRow("SELECT count(*) FROM discovery.pending_ids").Scan(&pending); err != nil || pending != 0 {
		t.Fatal(pending, err)
	}
	steps(t, e, due.Add(day))
	outstanding(t, core, d.GroupRefresh)
}

func TestRescanGroupingAndQueueIsolation(t *testing.T) {
	store, core, e := setup(t, 5)
	steps(t, e, clock.Add(-32*day))
	items := []d.MetadataResult{observed(5, clock.Add(-2*time.Hour), 1)}
	for i, age := range []time.Duration{7 * day, 7*day + time.Hour, 31 * day, 7*day - time.Minute} {
		items = append(items, d.MetadataResult{
			ProjectID:  d.ProjectID(i + 1),
			Outcome:    d.OutcomeInaccessible,
			ObservedAt: ptr(clock.Add(-age)),
		})
	}
	finish(core, outstanding(t, core, d.GroupDiscovery), clock.Add(-2*time.Hour), items...)
	steps(t, e, clock.Add(-2*time.Hour))
	earlier := outstanding(t, core, d.GroupRescan)
	if !slices.Equal(earlier.Payload.(d.MetadataPayload).ProjectIDs, []d.ProjectID{3}) {
		t.Fatal(earlier)
	}
	finish(core, earlier, clock, d.MetadataResult{
		ProjectID:  3,
		Outcome:    d.OutcomeInaccessible,
		ObservedAt: ptr(clock),
	})
	core.feedback = d.QueueFull
	steps(t, e, clock)
	waiting, err := store.WaitingGroup(t.Context(), d.GroupRescan)
	if err != nil || waiting == nil {
		t.Fatal(waiting, err)
	}
	p := waiting.Spec.Payload.(d.MetadataPayload)
	if !slices.Equal(p.ProjectIDs, []d.ProjectID{1, 2}) || !waiting.Spec.EligibleAt.Equal(clock) {
		t.Fatal(p, waiting.Spec.EligibleAt)
	}
	if _, err = store.DB.Exec("UPDATE discovery.targets SET next_check_at=$1", clock); err != nil {
		t.Fatal(err)
	}
	core.feedback = d.Accepted
	steps(t, e, clock.Add(time.Second))
	outstanding(t, core, d.GroupRefresh)
	if len(core.tasks) != 3 {
		t.Fatal("rescan retried early")
	}
	steps(t, e, clock.Add(time.Minute))
	if outstanding(t, core, d.GroupRescan).WorkKey != waiting.WorkKey {
		t.Fatal("work key changed")
	}
}

func TestRefreshSaveOnly(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	finish(core, outstanding(t, core, d.GroupDiscovery), clock, observed(1, clock, 1))
	now := clock.Add(day)
	steps(t, e, now)
	item := observed(1, now, 2)
	item.Outcome = d.OutcomeSaveFailed
	item.ErrorCode = ptr(d.ErrorCode("storage"))
	item.RecoveryRef = ptr(d.RecoveryRef("saved-result"))
	item.ReceiptRef = nil
	finish(core, outstanding(t, core, d.GroupRefresh), now, item)
	steps(t, e, now)
	save := outstanding(t, core, d.GroupRefresh)
	if *save.EstimatedUsage.HTTPRequests != 0 || save.ExpectedValue != 0 {
		t.Fatal(save)
	}
	restored := observed(1, now, 2)
	restored.Changed = ptr(true)
	finish(core, save, now.Add(time.Hour), restored)
	steps(t, e, now.Add(time.Hour))
	var due time.Time
	var raw []byte
	if err := store.DB.QueryRow("SELECT next_check_at,heat_source FROM discovery.targets").Scan(&due, &raw); err != nil || !due.Equal(now.Add(day)) {
		t.Fatal(due, err)
	}
	var source d.HeatSource
	if err := json.Unmarshal(raw, &source); err != nil || source.CompleteSamples != 1 {
		t.Fatal(source, err)
	}
}

type archiveHistory struct {
	from time.Time // 模拟可见的上次观察时间
}

func (a archiveHistory) ReadMetrics(_ context.Context, ids []d.ProjectID, from, to time.Time) (map[d.ProjectID][]d.Observation, error) {
	if len(ids) > 100 || to.Sub(from) > 90*day {
		return nil, d.ErrConflict
	}
	out := map[d.ProjectID][]d.Observation{}
	for _, id := range ids {
		out[id] = []d.Observation{*observed(id, a.from, 0).Snapshot}
	}
	return out, nil
}

func TestDailyReferenceAndStaleRefresh(t *testing.T) {
	store, core, e := setup(t, 101)
	store.History = archiveHistory{from: clock.Add(-day)}
	e.Store = store
	steps(t, e, clock)
	var items []d.MetadataResult
	for id := d.ProjectID(1); id <= 101; id++ {
		item := observed(id, clock, d.Count(id))
		item.SharedAt = nil
		items = append(items, item)
	}
	finish(core, outstanding(t, core, d.GroupDiscovery), clock, items...)
	steps(t, e, clock)
	now := clock.Add(day)
	steps(t, e, now)
	task := outstanding(t, core, d.GroupRefresh)
	id := task.Payload.(d.MetadataPayload).ProjectIDs[0]
	current := observed(id, now, 300)
	current.SharedAt = nil
	current.Changed = ptr(true)
	finish(core, task, now, current)
	e.Settings.Enabled = false
	steps(t, e, now)
	var level int
	var due time.Time
	if err := store.DB.QueryRow("SELECT heat,next_check_at FROM discovery.targets WHERE project_id=$1", id).Scan(&level, &due); err != nil || level != 1 || !due.Equal(now.Add(day)) {
		t.Fatal(level, due, err)
	}
	var raw []byte
	if err := store.DB.QueryRow("SELECT facts->'heat'->$1::text FROM discovery.inbox WHERE task_id=$2", fmt.Sprint(id), task.WorkKey).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var grade d.HeatDecision
	if err := json.Unmarshal(raw, &grade); err != nil || grade.Reason != "rapid" || grade.Score == nil || *grade.Score != 100 || len(grade.Samples) != 3 {
		t.Fatal(grade, err)
	}
	if _, err := store.DB.Exec("UPDATE discovery.targets SET next_check_at=NULL WHERE project_id<>$1", id); err != nil {
		t.Fatal(err)
	}
	e.Settings.Enabled = true
	steps(t, e, due)
	stale := outstanding(t, core, d.GroupRefresh)
	finish(core, stale, due, items[id-1])
	e.Settings.Enabled = false
	steps(t, e, due)
	var last, next time.Time
	if err := store.DB.QueryRow("SELECT heat_updated_at,next_check_at FROM discovery.targets WHERE project_id=$1", id).Scan(&last, &next); err != nil || !last.Equal(now) || !next.Equal(due) {
		t.Fatal(last, next, err)
	}
}

func TestRefreshRejectionKeepsObservation(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	finish(core, outstanding(t, core, d.GroupDiscovery), clock, observed(1, clock, 1))
	core.feedback = d.Rejected
	steps(t, e, clock.Add(day))
	var ok bool
	err := store.DB.QueryRow(`SELECT t.next_check_at IS NULL AND t.last_success_at=$1 AND t.status='blocked' AND s.outcome='rejected'
 FROM discovery.targets t JOIN discovery.submissions s USING(target_id)`, clock).Scan(&ok)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
}

func TestRescanSaveFailureCountsOnceWithoutReusableResult(t *testing.T) {
	store, core, e := setup(t, 1)
	steps(t, e, clock)
	finish(core, outstanding(t, core, d.GroupDiscovery), clock, d.MetadataResult{
		ProjectID:  1,
		Outcome:    d.OutcomeInaccessible,
		ObservedAt: ptr(clock),
	})
	now := clock.Add(7 * day)
	steps(t, e, now)
	failed := observed(1, now, 1)
	failed.Outcome = d.OutcomeSaveFailed
	failed.ErrorCode = ptr(d.ErrorCode("storage"))
	failed.ReceiptRef = nil
	failed.IndexedNew = nil
	finish(core, outstanding(t, core, d.GroupRescan), now, failed)
	steps(t, e, now)
	fetch := outstanding(t, core, d.GroupRescan)
	if fetch.ExpectedValue != 0 || *fetch.EstimatedUsage.HTTPRequests != 1 {
		t.Fatal(fetch)
	}
	finish(core, fetch, now.Add(time.Minute), observed(1, now.Add(time.Minute), 1))
	steps(t, e, now.Add(time.Minute))
	var positive, total int
	if err := store.DB.QueryRow("SELECT sum(follow_positive),sum(follow_total) FROM discovery.inbox").Scan(&positive, &total); err != nil || positive != 1 || total != 1 {
		t.Fatal(positive, total, err)
	}
}
