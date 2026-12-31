package postgres_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	pg "github.com/goplus/rescratch/internal/discovery/postgres"
)

func TestMetadataOnlySkipsAvatar(t *testing.T) {
	_, core, engine := setup(t, 1)
	steps(t, engine, clock)
	p, ok := core.tasks["index:v1:1-1:1"].Payload.(d.MetadataPayload)
	if !ok || p.CollectAvatar {
		t.Fatal("metadata-only task must skip avatar checks", p)
	}
}

func TestAvatarRefreshPreservesBackoff(t *testing.T) {
	store, core, engine := setup(t, 1)
	engine.Settings.Track = []d.TaskType{d.TaskArchive}
	steps(t, engine, clock)
	const key = "index:v1:1-1:1"
	sub, err := store.SubmissionForTask(t.Context(), key)
	if err != nil || sub == nil || !sub.Spec.Payload.(d.MetadataPayload).CollectAvatar {
		t.Fatal(sub, err)
	}
	due := clock.Add(time.Hour)
	_, err = store.DB.Exec(`INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at,last_observed_at,retry_round,checkpoint)
 VALUES(2,$1,'avatar:22','blocked',$2,$3,2,'{"Avatar":{"ProjectID":2,"UserID":22,"Username":"old"}}')`, d.TaskRepair, due, clock)
	if err != nil {
		t.Fatal(err)
	}
	item := saved(1, clock.Add(time.Second))
	item.Avatar = &d.AvatarPayload{ProjectID: 1, UserID: 22, Username: "new"}
	complete(core, key, []d.MetadataResult{item})
	engine.Settings.Enabled = false
	steps(t, engine, clock.Add(time.Minute))
	var ok bool
	err = store.DB.QueryRow(`SELECT status='blocked' AND retry_round=2 AND next_check_at=$1 AND project_id=1
 AND checkpoint->'Avatar'='{"ProjectID":1,"UserID":22,"Username":"new"}'::jsonb
 FROM discovery.targets WHERE item_key='avatar:22'`, due).Scan(&ok)
	if err != nil || !ok {
		t.Fatal("stale author or lost backoff", err)
	}
}

func TestAvatarDedupAndRetry(t *testing.T) {
	store, core, engine := setup(t, 2)
	ctx := t.Context()
	engine.Settings.Track = []d.TaskType{d.TaskArchive}
	steps(t, engine, clock)
	items := []d.MetadataResult{saved(1, clock), saved(2, clock)}
	for i := range items {
		items[i].Avatar = &d.AvatarPayload{ProjectID: items[i].ProjectID, UserID: 22, Username: "creator"}
	}
	complete(core, "index:v1:1-2:1", items)
	now := clock.Add(time.Minute)
	receive := func(event d.InboxEvent) {
		t.Helper()
		cursor, err := store.Cursor(ctx, "review")
		if err != nil {
			t.Fatal(err)
		}
		if err = store.Receive(ctx, cursor, d.EventPage{Events: []d.InboxEvent{event}}, now); err != nil {
			t.Fatal(err)
		}
	}
	receive(core.events[0])
	if err := store.Apply(ctx, core.events[0], items, []d.TaskType{d.TaskArchive}, now); err != nil {
		t.Fatal(err)
	}
	client := collectionClient{Store: store}
	claim := func() *d.Submission {
		t.Helper()
		sub, _, err := store.ClaimCollection(ctx, d.GroupRepair, now, d.CollectionDefaults{}, client)
		if err != nil {
			t.Fatal(err)
		}
		return sub
	}
	for attempt := range 2 {
		sub := claim()
		if sub == nil {
			t.Fatal("missing avatar task", attempt)
		}
		a := sub.Spec.Payload.(d.AvatarPayload)
		if a.UserID != 22 || a.Username != "creator" {
			t.Fatal(a)
		}
		f, err := client.SubmitTask(ctx, sub.Spec)
		if err != nil {
			t.Fatal(err)
		}
		if err = store.RecordFeedback(ctx, sub.WorkKey, f, now); err != nil {
			t.Fatal(err)
		}
		if claim() != nil {
			t.Fatal("duplicate avatar in flight")
		}
		snap, err := client.GetTask(ctx, f.TaskID)
		if err != nil {
			t.Fatal(err)
		}
		event := *snap.Terminal
		var result *d.CollectionResult
		if attempt == 0 {
			event.TaskStatus = d.TaskFailed
			event.ResultRef = nil
		} else {
			result = &d.CollectionResult{ProjectID: a.ProjectID, AvatarUserID: 22, Receipt: ptr(d.ReceiptRef("avatar:22"))}
		}
		receive(event)
		if result != nil {
			for _, invalid := range []d.CollectionResult{
				{ProjectID: a.ProjectID, AvatarUserID: 23, Receipt: result.Receipt},
				{ProjectID: a.ProjectID, AvatarUserID: 22, Receipt: ptr(d.ReceiptRef("avatar:23"))},
				{ProjectID: a.ProjectID, AvatarUserID: 22, Receipt: result.Receipt, Repair: &d.RepairResult{}},
				{ProjectID: a.ProjectID, AvatarUserID: 22, Recovery: ptr(d.RecoveryRef("repair"))},
			} {
				if err := store.ApplyCollection(ctx, event, &invalid, now); !errors.Is(err, d.ErrConflict) {
					t.Fatalf("invalid avatar result %+v: %v", invalid, err)
				}
			}
		}
		if err = store.ApplyCollection(ctx, event, result, now); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Minute)
	}
	if claim() != nil {
		t.Fatal("successful avatar scheduled again")
	}
	var count int
	if err := store.DB.QueryRow(`SELECT count(*) FROM discovery.targets WHERE item_key='avatar:22' AND status='done' AND generation=2`).Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
}

func TestCollectionRestart(t *testing.T) {
	testCollection(t, true)
}
func TestUnverifiedReferenceStaysOpen(t *testing.T) {
	testCollection(t, false)
}
func testCollection(t *testing.T, allVerified bool) {
	t.Helper()
	store, _, engine := setup(t, 2)
	client := collectionClient{Store: store}
	store.VerifyReferences = func(ctx context.Context, refs []pg.AssetReference, a d.AssetMD5Ext, receipt d.ReceiptRef) (map[pg.AssetReference]bool, error) {
		verified := map[pg.AssetReference]bool{}
		for _, ref := range refs {
			if !allVerified && ref.Project == 2 {
				continue
			}
			ok, err := client.VerifyReference(ctx, ref.Project, ref.Version, a, receipt)
			if err != nil {
				return nil, err
			}
			verified[ref] = ok
		}
		return verified, nil
	}
	engine.Core = client
	engine.Results = client
	engine.Defaults = client
	engine.Settings.Track = []d.TaskType{d.TaskArchive, d.TaskComments}
	engine.Settings.Collection = d.CollectionDefaults{
		Archive:     .8,
		InitialMean: 10,
		SaveRate:    .9,
		Repair:      map[d.RepairReason]float64{d.RepairLost: .8},
	}
	ctx := t.Context()
	now := time.Now().UTC().Truncate(time.Microsecond)
	for i := 0; i < 7; i++ {
		if err := engine.Reconcile(ctx, now); err != nil {
			t.Fatal(err)
		}
		steps(t, engine, now)
		now = now.Add(time.Minute)
	}
	// 同一任务由查询和订阅分别送达，第二个事件只推进游标。
	var task d.TaskID
	if err := store.DB.QueryRowContext(ctx, `SELECT task_id FROM discovery.submissions WHERE spec->>'group'=$1`, d.GroupComments).Scan(&task); err != nil {
		t.Fatal(err)
	}
	snapshot, err := client.GetTask(ctx, task)
	if err != nil {
		t.Fatal(err)
	}
	page, err := client.ReadResult(ctx, *snapshot.Terminal.ResultRef, nil, 1)
	if err != nil {
		t.Fatal(err)
	}
	page.Collection.Comments.SampledAt = page.Collection.Comments.SampledAt.In(time.FixedZone("other", 8*3600))
	if err = store.ApplyCollection(ctx, *snapshot.Terminal, page.Collection, now); err != nil {
		t.Fatal(err)
	}
	snapshot.Terminal.ID = "duplicate"
	cursor, err := store.Cursor(ctx, engine.Subscription)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Receive(ctx, cursor, d.EventPage{Events: []d.InboxEvent{*snapshot.Terminal}}, now); err != nil {
		t.Fatal(err)
	}
	engine.Settings.Enabled = false
	steps(t, engine, now.Add(2*24*time.Hour))
	var samples int
	if err = store.DB.QueryRowContext(ctx, `SELECT count(*) FROM discovery.inbox WHERE task_id=$1 AND facts ? 'collection'`, task).Scan(&samples); err != nil || samples != 1 {
		t.Fatal(samples, err)
	}
	for group, want := range map[d.Group]int{d.GroupComments: 2, d.GroupArchive: 2, d.GroupRepair: 1} {
		var n int
		if err := store.DB.QueryRowContext(ctx, `SELECT count(*) FROM discovery.submissions WHERE spec->>'group'=$1 AND outcome='saved'`, group).Scan(&n); err != nil || n != want {
			t.Fatalf("%s got %d want %d: %v", group, n, want, err)
		}
	}
	want := 2
	if !allVerified {
		want = 1
	}
	var complete int
	if err := store.DB.QueryRowContext(ctx, `SELECT count(*) FROM discovery.targets WHERE status='done' AND item_key LIKE 'sha256:%'`).Scan(&complete); err != nil || complete != want {
		t.Fatal(complete, err)
	}
	engine.Settings.Enabled = true
	engine.Settings.Track = []d.TaskType{d.TaskComments}
	for _, days := range []int{2, 10} {
		at := now.AddDate(0, 0, days)
		for i := 0; i < 3; i++ {
			if err := engine.Reconcile(ctx, at); err != nil {
				t.Fatal(err)
			}
			steps(t, engine, at)
			at = at.Add(time.Minute)
		}
		var scheduled int
		if err := store.DB.QueryRowContext(ctx, `SELECT count(*) FROM discovery.targets WHERE task_type=$1 AND last_success_at>=$2 AND next_check_at=last_success_at+interval '168 hours'`, d.TaskComments, now.AddDate(0, 0, days)).Scan(&scheduled); err != nil || scheduled != 2 {
			t.Fatal(days, scheduled, err)
		}
	}
}

func TestArchiveReusesSourceAndRepairOwner(t *testing.T) {
	t.Run("complete result", func(t *testing.T) { testRepairOwner(t, true) })
	t.Run("partial result requires archive", func(t *testing.T) { testRepairOwner(t, false) })
}

func testRepairOwner(t *testing.T, complete bool) {
	store, _, _ := setup(t, 2)
	ctx := t.Context()
	client := collectionClient{Store: store}
	now := time.Now().UTC().Truncate(time.Microsecond)
	version := d.VersionID(strings.Repeat("a", 64))
	asset := d.AssetMD5Ext(strings.Repeat("b", 32) + ".png")
	store.CurrentArchive = func(_ context.Context, id d.ProjectID, modified time.Time) (*d.ArchiveResult, error) {
		if !modified.Equal(now) {
			t.Fatal(modified)
		}
		return &d.ArchiveResult{
			Version: version,
			Missing: []d.AssetMD5Ext{asset, asset},
			Errors:  map[d.AssetMD5Ext]d.RepairReason{asset: d.RepairTimeout},
		}, nil
	}
	for id := 1; id <= 2; id++ {
		_, err := store.DB.ExecContext(ctx, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,last_observed_at,observed_modified_at,next_check_at,checkpoint)
 VALUES($1,$2,'check','active',$3,$3,$3,'{"Observation":"example"}')`, id, d.TaskArchive, now)
		if err != nil {
			t.Fatal(err)
		}
		sub, _, err := store.ClaimCollection(ctx, d.GroupArchive, now, d.CollectionDefaults{}, client)
		if err != nil || sub != nil {
			t.Fatal(sub, err)
		}
	}
	cold := d.CollectionDefaults{Repair: map[d.RepairReason]float64{d.RepairTimeout: .7}}
	sub, _, err := store.ClaimCollection(ctx, d.GroupRepair, now, cold, client)
	if err != nil || sub == nil || sub.Spec.ExpectedValue != 700 {
		t.Fatal(sub, err)
	}
	if err = store.RecordFeedback(ctx, sub.WorkKey, d.Feedback{
		WorkKey: sub.WorkKey,
		Group:   d.GroupRepair,
		Kind:    d.Rejected,
		Reason:  "bad_file",
	}, now); err != nil {
		t.Fatal(err)
	}
	next, _, err := store.ClaimCollection(ctx, d.GroupRepair, now, cold, client)
	if err != nil || next == nil || next.Spec.Payload.(d.RepairPayload).ProjectID != 2 {
		t.Fatal(next, err)
	}

	feedback, err := client.SubmitTask(ctx, next.Spec)
	if err != nil {
		t.Fatal(err)
	}
	if err = store.RecordFeedback(ctx, next.WorkKey, feedback, now); err != nil {
		t.Fatal(err)
	}
	snapshot, err := client.GetTask(ctx, feedback.TaskID)
	if err != nil {
		t.Fatal(err)
	}
	event := *snapshot.Terminal
	cursor, err := store.Cursor(ctx, "review")
	if err != nil {
		t.Fatal(err)
	}
	if err = store.Receive(ctx, cursor, d.EventPage{Events: []d.InboxEvent{event}}, now); err != nil {
		t.Fatal(err)
	}
	calls := 0
	store.VerifyReferences = func(ctx context.Context, refs []pg.AssetReference, a d.AssetMD5Ext, receipt d.ReceiptRef) (map[pg.AssetReference]bool, error) {
		calls++
		if len(refs) != 2 {
			t.Fatalf("want both references in one batch: %v", refs)
		}
		result := map[pg.AssetReference]bool{refs[0]: true, refs[1]: false}
		return result, nil
	}
	refs := []d.RepairReference{{ProjectID: 1, VersionID: version, Resolved: true}}
	wantCalls := 1
	if complete {
		refs = append(refs, d.RepairReference{ProjectID: 2, VersionID: version, Resolved: false})
		wantCalls = 0
	}
	valid := d.CollectionResult{ProjectID: 2, Receipt: ptr(d.ReceiptRef("saved")), Repair: &d.RepairResult{
		Asset: asset, Stored: ptr(true), Verified: ptr(true), References: refs,
	}}
	for _, bad := range []d.CollectionResult{
		{ProjectID: 1, Receipt: valid.Receipt, Repair: valid.Repair},
		{ProjectID: 2, Receipt: ptr(d.ReceiptRef("")), Repair: valid.Repair},
		{ProjectID: 2, Receipt: valid.Receipt, Repair: valid.Repair, Comments: &d.CommentPage{}},
		{ProjectID: 2, Receipt: valid.Receipt, Repair: &d.RepairResult{Asset: fixtureAsset, Verified: ptr(true)}},
	} {
		if err = store.ApplyCollection(ctx, event, &bad, now); !errors.Is(err, d.ErrConflict) || calls != 0 {
			t.Fatalf("invalid result: err=%v checks=%d", err, calls)
		}
	}
	for i := 0; i < 2; i++ {
		if err = store.ApplyCollection(ctx, event, &valid, now); err != nil || calls != wantCalls {
			t.Fatalf("apply %d err=%v checks=%d", i, err, calls)
		}
	}
	var statuses []string
	rows, err := store.DB.QueryContext(ctx, `SELECT status FROM discovery.targets WHERE task_type=$1 AND checkpoint->>'Asset'=$2 ORDER BY project_id`, d.TaskRepair, asset)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var status string
		if err := rows.Scan(&status); err != nil {
			t.Fatal(err)
		}
		statuses = append(statuses, status)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	wantSecond := d.TargetBlocked
	if len(statuses) != 2 || statuses[0] != string(d.TargetDone) || statuses[1] != string(wantSecond) {
		t.Fatalf("shared repair statuses=%v", statuses)
	}
	if !complete {
		var next *time.Time
		if err := store.DB.QueryRow(`SELECT next_check_at FROM discovery.targets WHERE task_type=$1 AND checkpoint->>'Asset'=$2 AND status='blocked'`, d.TaskRepair, asset).Scan(&next); err != nil || next == nil || !next.After(now.Add(23*time.Hour)) {
			t.Fatalf("unresolved shared repair next_check_at=%v err=%v", next, err)
		}
	}
}

func archiveChecks(t *testing.T, count int) (*pg.Store, d.Engine, time.Time) {
	t.Helper()
	s, _, e := setup(t, count)
	now := time.Now().UTC().Truncate(time.Microsecond)
	e.Settings.Track = []d.TaskType{d.TaskArchive}
	e.Defaults = collectionClient{Store: s}
	execCheck(t, s, "UPDATE discovery.scan_ranges SET next_id=0")
	execCheck(t, s, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,last_observed_at,observed_modified_at,next_check_at,checkpoint)
 SELECT id,$1,'check','active',$2,$2,$2,'{"Observation":"example"}' FROM generate_series(1,$3) id`, d.TaskArchive, now, count)
	return s, e, now
}
func execCheck(t *testing.T, s *pg.Store, q string, args ...any) {
	t.Helper()
	if _, err := s.DB.ExecContext(t.Context(), q, args...); err != nil {
		t.Fatal(err)
	}
}
func TestArchiveLookupIsolation(t *testing.T) {
	s, e, now := archiveChecks(t, 2)
	failed := errors.New("offline")
	var ids []d.ProjectID
	s.CurrentArchive = func(_ context.Context, id d.ProjectID, _ time.Time) (*d.ArchiveResult, error) {
		ids = append(ids, id)
		if id == 1 {
			return nil, failed
		}
		return &d.ArchiveResult{Version: d.VersionID(strings.Repeat("a", 64)), Complete: true}, nil
	}
	for i, at := range []time.Time{now, now, now.Add(time.Hour)} {
		_, err := e.Step(t.Context(), at)
		if !errors.Is(err, []error{failed, nil, failed}[i]) || len(ids) != i+1 || ids[i] != []d.ProjectID{1, 2, 1}[i] {
			t.Fatal(ids, err)
		}
	}
}
func TestArchiveProgress(t *testing.T) {
	s, e, now := archiveChecks(t, 2)
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) {
		return &d.ArchiveResult{Version: d.VersionID(strings.Repeat("a", 64)), Complete: true}, nil
	}
	for _, want := range []bool{true, true, false} {
		if got, err := e.Step(t.Context(), now); err != nil || got != want {
			t.Fatal(got, want, err)
		}
	}
}
func TestArchiveManifest(t *testing.T) {
	s, e, now := archiveChecks(t, 2)
	v := d.VersionID(strings.Repeat("a", 64))
	a, b := fixtureAsset, d.AssetMD5Ext(strings.Repeat("d", 32)+".png")
	result := d.ArchiveResult{Version: v, Missing: []d.AssetMD5Ext{a, b}, Errors: map[d.AssetMD5Ext]d.RepairReason{a: d.RepairLost, b: d.RepairLost}}
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return &result, nil }
	execCheck(t, s, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,last_observed_at) VALUES(1,$1,$2,'done',$3)`, d.TaskArchive, "sha256:"+string(v), now.Add(time.Minute))
	check := func(want int) {
		t.Helper()
		now = now.Add(2 * time.Minute)
		if _, _, err := s.ClaimCollection(t.Context(), d.GroupArchive, now, e.Settings.Collection, e.Defaults); err != nil {
			t.Fatal(err)
		}
		var n int
		if err := s.DB.QueryRow("SELECT count(*) FROM discovery.targets WHERE task_type=$1 AND status<>'done' AND next_check_at IS NOT NULL", d.TaskRepair).Scan(&n); err != nil || n != want {
			t.Fatal(n, want, err)
		}
	}
	check(2)
	check(4)
	for i, want := range []int{3, 2} {
		execCheck(t, s, "UPDATE discovery.targets SET status='active',next_check_at=$1,last_observed_at=$1 WHERE project_id=1 AND item_key='check'", now)
		result.Missing = result.Missing[1:]
		result.Complete = i == 1
		check(want)
	}
	var id int
	if err := s.DB.QueryRow("SELECT DISTINCT project_id FROM discovery.targets WHERE task_type=$1 AND status<>'done'", d.TaskRepair).Scan(&id); err != nil || id != 2 {
		t.Fatal(id, err)
	}
}
func TestCommentsInaccessible(t *testing.T) {
	s, _, e := setup(t, 1)
	now := time.Now().UTC().Truncate(time.Microsecond)
	steps(t, e, now)
	execCheck(t, s, `INSERT INTO discovery.pending_ids(origin_key,reason,members,last_failure_key,inaccessible_since,last_inaccessible_at)
 SELECT work_key,'unknown','{[1,2)}',work_key,$1,$1 FROM discovery.submissions`, now)
	execCheck(t, s, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at,checkpoint,retry_round)
 VALUES(1,$1,'roots','blocked',$2,'{"Comments":{"Stream":"roots","PageNo":2,"NextCursor":"next"}}',1)`, d.TaskComments, now)
	claim := func() *d.Submission {
		sub, _, err := s.ClaimCollection(t.Context(), d.GroupComments, now, d.CollectionDefaults{InitialMean: 10, SaveRate: .9}, collectionClient{Store: s})
		if err != nil {
			t.Fatal(err)
		}
		return sub
	}
	if claim() != nil {
		t.Fatal("retried inaccessible project")
	}
	execCheck(t, s, "UPDATE discovery.targets SET recovery_ref='saved' WHERE item_key='roots'")
	sub := claim()
	if sub == nil {
		t.Fatal("save blocked")
	}
	p := sub.Spec.Payload.(d.CommentsPayload)
	if p.RecoveryRef == nil || p.Cursor == nil || *p.Cursor != "next" {
		t.Fatal(p)
	}
}

func TestArchiveLookupNewObservation(t *testing.T) {
	s, e, now := archiveChecks(t, 1)
	failed := errors.New("offline")
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) {
		execCheck(t, s, `UPDATE discovery.targets SET checkpoint='{"Observation":"new"}' WHERE item_key='check'`)
		return nil, failed
	}
	if _, err := e.Step(t.Context(), now); !errors.Is(err, failed) {
		t.Fatal(err)
	}
	var due time.Time
	if err := s.DB.QueryRow("SELECT next_check_at FROM discovery.targets WHERE item_key='check' AND status='active'").Scan(&due); err != nil || !due.Equal(now) {
		t.Fatal(due, err)
	}
}
func TestArchiveLookupNewerVersion(t *testing.T) {
	s, e, now := archiveChecks(t, 1)
	v := d.VersionID(strings.Repeat("a", 64))
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) {
		execCheck(t, s, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,last_observed_at) VALUES(1,$1,$2,'done',$3)`, d.TaskArchive, "sha256:"+string(v), now.Add(time.Second))
		return &d.ArchiveResult{Version: v, Missing: []d.AssetMD5Ext{fixtureAsset}}, nil
	}
	steps(t, e, now)
	var due time.Time
	if err := s.DB.QueryRow(`SELECT next_check_at FROM discovery.targets WHERE item_key='check' AND status='active'
 AND NOT EXISTS(SELECT 1 FROM discovery.targets WHERE task_type=$1)`, d.TaskRepair).Scan(&due); err != nil || !due.After(now) {
		t.Fatal(due, err)
	}
}
func TestCommentsInaccessibleAfterQueueFull(t *testing.T) {
	s, _, e := setup(t, 1)
	now := time.Now().UTC().Truncate(time.Microsecond)
	steps(t, e, now)
	execCheck(t, s, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,next_check_at)
 VALUES(1,$1,'roots','blocked',$2)`, d.TaskComments, now)
	claim := func() *d.Submission {
		sub, _, err := s.ClaimCollection(t.Context(), d.GroupComments, now, d.CollectionDefaults{InitialMean: 10, SaveRate: .9}, collectionClient{Store: s})
		if err != nil || sub == nil {
			t.Fatal(sub, err)
		}
		return sub
	}
	sub := claim()
	if err := s.RecordFeedback(t.Context(), sub.WorkKey, d.Feedback{WorkKey: sub.WorkKey, Group: d.GroupComments, Kind: d.QueueFull, RetryAt: &now}, now); err != nil {
		t.Fatal(err)
	}
	execCheck(t, s, `INSERT INTO discovery.pending_ids(origin_key,reason,members,last_failure_key,inaccessible_since,last_inaccessible_at)
 SELECT work_key,'inaccessible','{[1,2)}',work_key,$1,$1 FROM discovery.submissions WHERE range_id IS NOT NULL`, now)
	if ready, err := s.PrepareSend(t.Context(), sub.WorkKey, now, true); err != nil || ready {
		t.Fatal(ready, err)
	}
	execCheck(t, s, "DELETE FROM discovery.pending_ids")
	if claim().WorkKey == sub.WorkKey {
		t.Fatal("stale submission")
	}
}
func TestArchiveManifestLateRepair(t *testing.T) {
	s, e, now := archiveChecks(t, 1)
	ctx := t.Context()
	client := collectionClient{Store: s}
	e.Core = client
	e.Results = client
	e.Settings.Collection.Repair = map[d.RepairReason]float64{d.RepairLost: .8}
	result := d.ArchiveResult{Version: d.VersionID(strings.Repeat("a", 64)), Missing: []d.AssetMD5Ext{fixtureAsset}, Errors: map[d.AssetMD5Ext]d.RepairReason{fixtureAsset: d.RepairLost}}
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) { return &result, nil }
	steps(t, e, now)
	// 归档检查和修复并行，首轮修复可能早于缺件落库。先确保修复在途，再让清单完成。
	steps(t, e, now)
	var inFlight int
	if err := s.DB.QueryRow(`SELECT count(*) FROM discovery.submissions JOIN discovery.targets USING(target_id)
 WHERE task_type=$1 AND task_id IS NOT NULL AND applied_at IS NULL`, d.TaskRepair).Scan(&inFlight); err != nil || inFlight != 1 {
		t.Fatal(inFlight, err)
	}
	now = now.Add(time.Minute)
	result.Complete = true
	result.Missing = nil
	execCheck(t, s, "UPDATE discovery.targets SET status='active',next_check_at=$1 WHERE item_key='check'", now)
	steps(t, e, now)
	if err := e.Reconcile(ctx, now); err != nil {
		t.Fatal(err)
	}
	steps(t, e, now)
	var outcome string
	if err := s.DB.QueryRow(`SELECT outcome FROM discovery.submissions JOIN discovery.targets USING(target_id)
 WHERE status='done' AND next_check_at IS NULL AND task_type=$1`, d.TaskRepair).Scan(&outcome); err != nil || outcome != "superseded" {
		t.Fatal(outcome, err)
	}
}

func TestArchiveOnDemandStopsWithoutRepairs(t *testing.T) {
	s, e, now := archiveChecks(t, 2)
	s.CurrentArchive = func(context.Context, d.ProjectID, time.Time) (*d.ArchiveResult, error) {
		return &d.ArchiveResult{Version: d.VersionID(strings.Repeat("a", 64)), OnDemand: true}, nil
	}
	for _, want := range []bool{true, true, false} {
		if got, err := e.Step(t.Context(), now); err != nil || got != want {
			t.Fatal(got, want, err)
		}
	}
	var n int
	if err := s.DB.QueryRow("SELECT count(*) FROM discovery.targets WHERE task_type=$1", d.TaskRepair).Scan(&n); err != nil || n != 0 {
		t.Fatal(n, err)
	}
}
