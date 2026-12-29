package collect

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	archive "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	"github.com/goplus/rescratch/internal/executor/upstream"
)

func TestExecutorAssetLimit(t *testing.T) {
	up := newParallelUpstream(t, 3, 10*time.Millisecond)
	server := httptest.NewTLSServer(up.handler(t))
	defer server.Close()
	w := Worker{collector: up.collector(server, &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}, nil)}
	w.ApplyExecutorLimits(time.Second, 1)
	out, err := w.collector.assets(t.Context(), upstream.RequestKey{Project: parallelProject}, "repo", up.names)
	if err != nil || len(out) != 3 || up.peak.Load() != 1 {
		t.Fatal(out, err, up.peak.Load())
	}
	for _, v := range out {
		if v.err != nil || v.object.SHA256 == "" {
			t.Fatal(v)
		}
	}
}
func TestExecutorBudget(t *testing.T) {
	db, run, cfg, a, c := workerWithPorts(t)
	w := newTestWorker(db, cfg, a, c)
	w.ApplyExecutorLimits(10*time.Millisecond, 1)
	p := executor.Progress{TaskID: uuid.NewString(), DispatchID: run.String(), Save: func(executor.Result) error { return nil }}
	r, err := w.execute(t.Context(), p, api.ProjectArchive, nil, func(ctx context.Context, _ *execution) error {
		if _, ok := ctx.Deadline(); !ok {
			t.Fatal("未设置预算")
		}
		<-ctx.Done()
		return ctx.Err()
	})
	if err == nil || err.Error() != "COLLECTION_BUDGET_EXCEEDED" || r.ActualDurationMS == nil {
		t.Fatal(r, err)
	}
}
func TestExecutorInvalidInputs(t *testing.T) {
	w := new(Worker)
	ctx := t.Context()
	p := executor.Progress{}
	if _, err := w.execute(ctx, p, api.ProjectMetadata, nil, nil); !errors.Is(err, executor.ErrInvalidDispatch) {
		t.Fatal(err)
	}
	p.DispatchID = uuid.NewString()
	p.Save = func(executor.Result) error { return nil }
	if _, err := w.execute(ctx, p, api.ProjectMetadata, new(d.RecoveryRef), nil); err == nil || err.Error() != "INVALID_RECOVERY_REF" {
		t.Fatal(err)
	}
	p.Previous.Checkpoint = []byte("{}")
	if _, err := w.execute(ctx, p, api.ProjectMetadata, nil, nil); err == nil || err.Error() != "INVALID_CHECKPOINT" {
		t.Fatal(err)
	}
	if _, err := w.ResultPage(ctx, executor.Run{}, 0, 0); !errors.Is(err, executor.ErrInvalidResult) {
		t.Fatal(err)
	}
	x := execution{w: w}
	if _, err := x.observeMetadata(ctx, 1, []byte("{}"), handler.ProjectMetadataPayload{}); err == nil || err.Error() != "INVALID_SAVED_OBSERVATION" {
		t.Fatal(err)
	}
	if _, err := x.comments(ctx, handler.CommentsPagePayload{}, 0); err == nil || err.Error() != "COMMENTS_UNAVAILABLE" {
		t.Fatal(err)
	}
	if _, err := x.repair(ctx, handler.AssetRepairPayload{}); err == nil || err.Error() != "REPAIR_UNAVAILABLE" {
		t.Fatal(err)
	}
	if err := x.publishVersion(ctx, handler.ProjectArchivePayload{VersionKey: "obs:test"}); err == nil || err.Error() != "OBSERVATION_UNAVAILABLE" {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		err  error
		code string
	}{
		{&upstream.RetryAfterError{ResumeAt: time.Now()}, "UPSTREAM_PAUSED"}, {&upstream.Failure{}, "UPSTREAM_UNAVAILABLE"},
		{&archive.Error{Kind: archive.Permission}, "ARCHIVE_PERMISSION_DENIED"}, {&archive.Error{Kind: archive.Conflict}, "ARCHIVE_REJECTED"},
		{errors.New("private"), "COLLECTION_UNAVAILABLE"},
	} {
		if got := classifyExecution(tc.err); got.Error() != tc.code {
			t.Fatal(got)
		}
	}
}

func TestExecutorRejectsInconsistentResults(t *testing.T) {
	db, run, cfg, a, c := workerWithPorts(t)
	w := newTestWorker(db, cfg, a, c)
	ctx := t.Context()
	p := executor.Progress{TaskID: uuid.NewString(), DispatchID: run.String(), Save: func(executor.Result) error { return executor.ErrStaleRun }}
	p.Previous.Checkpoint = []byte(`{"source":"` + uuid.NewString() + `"}`)
	if _, err := w.execute(ctx, p, api.ProjectArchive, nil, nil); err == nil || err.Error() != "INVALID_CHECKPOINT" {
		t.Fatal(err)
	}
	x := execution{w: w, source: run, run: run, progress: p, kind: api.ProjectArchive, started: time.Now()}
	if err := x.save(ctx); !errors.Is(err, executor.ErrStaleRun) {
		t.Fatal(err)
	}
	if _, _, err := x.beginItem(ctx, d.ProjectID(workerProject), "other"); err == nil || err.Error() != "ITEM_IDENTITY_CONFLICT" {
		t.Fatal(err)
	}
	if _, err := x.archive(ctx, handler.ProjectArchivePayload{ProjectID: 9}); err == nil {
		t.Fatal("接受不存在的归档记录")
	}
	if _, err := db.Exec(`UPDATE sync.collection_run_results SET receipt_json='{}',result_ref='broken',result_detail='{}',stage_input='{}' WHERE run_id=$1`, run); err != nil {
		t.Fatal(err)
	}
	if _, err := x.archive(ctx, handler.ProjectArchivePayload{ProjectID: d.ProjectID(workerProject)}); err == nil || err.Error() != "INVALID_ARCHIVE_RECEIPT" {
		t.Fatal(err)
	}
	w.discussionArchive = discussionFixture{}
	if _, err := x.comments(ctx, handler.CommentsPagePayload{ProjectID: d.ProjectID(workerProject)}, 0); err == nil || err.Error() != "INVALID_SAVED_PAGE" {
		t.Fatal(err)
	}
	for _, kind := range []api.TaskType{api.ProjectMetadata, api.ProjectArchive} {
		r := executor.Run{TaskType: kind, Result: executor.Result{ResultRef: "broken"}}
		for _, after := range []int64{0, workerProject} {
			if _, err := w.ResultPage(ctx, r, after, 1); !errors.Is(err, executor.ErrInvalidResult) {
				t.Fatal(err)
			}
		}
	}
	stop, cancel := context.WithCancel(ctx)
	cancel()
	_, _, begin := x.beginItem(stop, 1, "a")
	_, page := w.ResultPage(stop, executor.Run{Result: executor.Result{ResultRef: "broken"}}, 0, 1)
	_, comments := x.comments(stop, handler.CommentsPagePayload{}, 0)
	_, execute := w.execute(stop, p, api.ProjectMetadata, nil, nil)
	for _, err := range []error{begin, page, comments, execute, x.save(stop), x.metadata(stop, handler.ProjectMetadataPayload{})} {
		if !errors.Is(err, context.Canceled) {
			t.Fatal(err)
		}
	}
}

type executorCatalog struct {
	*workerCatalog
	lookupErr, repairErr error
	assetObject          *archive.Object
}

func (c executorCatalog) Receipt(context.Context, int64, string) (archive.Receipt, error) {
	return archive.Receipt{}, c.lookupErr
}
func (c executorCatalog) AssetReference(context.Context, int64, string, string) (archive.AssetReceipt, error) {
	return archive.AssetReceipt{RepoID: "repo", Object: c.assetObject}, c.lookupErr
}
func (c executorCatalog) RepairAsset(context.Context, int64, string, string, archive.Object) (archive.AssetReceipt, error) {
	return archive.AssetReceipt{}, c.repairErr
}

func TestExecutorArchiveRejectsUnverifiedEvidence(t *testing.T) {
	ctx := t.Context()
	p := handler.AssetRepairPayload{ProjectID: 1, AssetMD5Ext: "00000000000000000000000000000000.svg"}
	obj := objectOf([]byte("asset"))
	a := &archiveFixture{md5: map[string]Object{"00000000000000000000000000000000": obj}}
	x := execution{w: &Worker{collector: Collector{Archive: a}}}
	unavailable := errors.New("unavailable")
	for _, tc := range []struct {
		catalog executorCatalog
		code    string
	}{
		{executorCatalog{lookupErr: &archive.Error{Kind: archive.Conflict}}, "ASSET_NOT_REFERENCED"},
		{executorCatalog{lookupErr: unavailable}, "unavailable"},
		{executorCatalog{repairErr: unavailable}, "unavailable"},
		{executorCatalog{}, "INVALID_REPAIR_RECEIPT"},
	} {
		x.w.catalog = tc.catalog
		if _, err := x.repair(ctx, p); err == nil || err.Error() != tc.code {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		err  error
		code string
	}{{unavailable, "unavailable"}, {nil, "UNVERIFIABLE_OBSERVATION"}} {
		x.w.catalog = executorCatalog{lookupErr: tc.err}
		if err := x.publishVersion(ctx, handler.ProjectArchivePayload{ProjectID: 1, VersionKey: "obs:1"}); err == nil || err.Error() != tc.code {
			t.Fatal(err)
		}
	}
	x.w.collector.Archive = &unavailableArchive{}
	if _, err := x.repair(ctx, p); !errors.Is(err, errArchiveUnavailable) {
		t.Fatal(err)
	}
}

func TestExecutorRepairRecoveryReusesStoredObject(t *testing.T) {
	ctx := t.Context()
	name := "00000000000000000000000000000000.svg"
	obj := objectOf([]byte("saved"))
	catalog := executorCatalog{workerCatalog: &workerCatalog{}, assetObject: &obj}
	x := execution{w: &Worker{catalog: catalog, collector: Collector{Archive: &archiveFixture{md5: map[string]Object{name[:32]: obj}}}}}
	ref := d.RecoveryRef("asset/previous")
	out, err := x.repair(ctx, handler.AssetRepairPayload{ProjectID: 1, VersionKey: d.VersionKey(strings.Repeat("a", 64)), AssetMD5Ext: d.AssetMD5Ext(name), RecoveryRef: &ref})
	if err != nil || out.Repair == nil || out.Repair.Stored == nil || !*out.Repair.Stored {
		t.Fatal(out, err)
	}
}

func TestExecutorFrozenMetadataAndReceipt(t *testing.T) {
	ctx := t.Context()
	db, run, cfg, a, c := workerWithPorts(t)
	x := execution{w: newTestWorker(db, cfg, a, c), source: run, run: run, progress: executor.Progress{TaskID: uuid.NewString()}}
	raw := []byte(`{"sampled":"2026-01-01T00:00:00Z","status":"metadata","metadata":{"id":382035329,"public":true}}`)
	id := d.ProjectID(workerProject)
	c.stateErr = errArchiveUnavailable
	if _, err := x.observeMetadata(ctx, id, raw, handler.ProjectMetadataPayload{}); !errors.Is(err, errArchiveUnavailable) {
		t.Fatal(err)
	}
	c.stateErr = nil
	x.w.archive = &unavailableArchive{Archive: a}
	if _, err := x.observeMetadata(ctx, id, raw, handler.ProjectMetadataPayload{}); !errors.Is(err, errArchiveUnavailable) {
		t.Fatal(err)
	}
	x.w.archive = a
	for _, missing := range []bool{false, true} {
		c.publish = func(id int64, key string, _ json.RawMessage) (archive.Receipt, error) {
			if missing {
				return archive.Receipt{ProjectID: id, PublicationID: key, RepoID: c.state.RepoID, Status: archive.CollectionResultMetadata}, nil
			}
			return archive.Receipt{}, nil
		}
		if _, err := x.observeMetadata(ctx, id, raw, handler.ProjectMetadataPayload{}); err == nil || err.Error() != "INVALID_METADATA_RECEIPT" {
			t.Fatal(err)
		}
	}
	if *metadataErrorCode(context.Canceled) != "CANCELLED" || *metadataErrorCode(failure("INVALID")) != "INVALID" {
		t.Fatal("未保留错误分类")
	}
}

func TestDispatchAssetMembers(t *testing.T) {
	db, run, cfg, a, c := workerWithPorts(t)
	w := newTestWorker(db, cfg, a, c)
	obj := objectOf([]byte("saved"))
	w.catalog = executorCatalog{workerCatalog: &workerCatalog{}, assetObject: &obj}
	var items []d.BatchItem
	for _, v := range []string{"a", "b"} {
		items = append(items, d.BatchItem{Key: v, Asset: &d.AssetCollectPayload{Kind: d.AssetProject, Project: &d.RepairPayload{ProjectID: 1, VersionKey: d.VersionKey(strings.Repeat("a", 64)), AssetMD5Ext: d.AssetMD5Ext(strings.Repeat(v, 32) + ".svg"), RecoveryRef: new(d.RecoveryRef("frozen"))}}})
	}
	payload, _ := json.Marshal(d.BatchPayload{Batch: items})
	op := handler.Registry(w.Operations())[api.AssetCollect]
	p := executor.Progress{DispatchID: run.String(), TaskID: uuid.NewString(), Save: func(executor.Result) error { return nil }}
	dispatch := api.Dispatch{Payload: payload}
	result, err := op.Execute(t.Context(), dispatch, p)
	if err != nil {
		t.Fatal(err)
	}
	p.Previous = result
	if _, err = op.Execute(t.Context(), dispatch, p); err != nil {
		t.Fatal(err)
	}
	for i, v := range []string{"a", "b"} {
		page, err := w.ResultPage(t.Context(), executor.Run{TaskID: p.TaskID, Result: result}, int64(i), 1)
		if err != nil || len(page.Results) != 1 || page.Results[0].Key != v || page.Results[0].Result == nil || (page.NextCursor != nil) != (i == 0) {
			t.Fatal(page, err)
		}
	}
}

func TestMetadataCheckpointAudit(t *testing.T) {
	db, run, cfg, a, c := workerWithPorts(t)
	w := newTestWorker(db, cfg, a, c)
	p := executor.Progress{DispatchID: run.String(), Save: func(r executor.Result) error {
		if r.ActualUsage[api.HTTPRequests] != 1 || r.ActualUsage[api.DownloadBytes] != 17 {
			t.Fatal(r.ActualUsage)
		}
		return nil
	}}
	attempt := upstream.RequestAttempt{RunID: run, ProjectID: workerProject, EndpointKind: archive.EndpointMetadata, TargetIdentifier: "metadata", RequestedAt: time.Now(), ResponseBytes: new(int64(17)), HTTPStatus: new(int16(200)), Succeeded: true}
	if err := w.pg.Audit(t.Context(), attempt); err != nil {
		t.Fatal(err)
	}
	result, err := w.execute(t.Context(), p, api.ProjectMetadata, nil, func(ctx context.Context, x *execution) error {
		if x.baseline == nil {
			t.Fatal("missing audit baseline")
		}
		for range 20 {
			if err := x.save(ctx); err != nil {
				return err
			}
		}
		return w.pg.Audit(ctx, attempt)
	})
	if err != nil || result.ActualUsage[api.HTTPRequests] != 2 || result.ActualUsage[api.DownloadBytes] != 34 {
		t.Fatal(result, err)
	}
}
