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
		sub, err := store.ClaimCollection(ctx, d.GroupArchive, now, d.CollectionDefaults{}, client)
		if err != nil || sub != nil {
			t.Fatal(sub, err)
		}
	}
	cold := d.CollectionDefaults{Repair: map[d.RepairReason]float64{d.RepairTimeout: .7}}
	sub, err := store.ClaimCollection(ctx, d.GroupRepair, now, cold, client)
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
	next, err := store.ClaimCollection(ctx, d.GroupRepair, now, cold, client)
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
		return map[pg.AssetReference]bool{refs[0]: true, refs[1]: true}, nil
	}
	valid := d.CollectionResult{ProjectID: 2, Receipt: ptr(d.ReceiptRef("saved")), Repair: &d.RepairResult{Asset: asset, Verified: ptr(true)}}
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
		if err = store.ApplyCollection(ctx, event, &valid, now); err != nil || calls != 1 {
			t.Fatalf("apply %d err=%v checks=%d", i, err, calls)
		}
	}
}
