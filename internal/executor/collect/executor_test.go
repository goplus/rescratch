package collect

import (
	"context"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	archive "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/handler"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

func TestExecutorAssetLimit(t *testing.T) {
	up := newParallelUpstream(t, 3, 10*time.Millisecond)
	server := httptest.NewTLSServer(up.handler(t))
	defer server.Close()
	w := Worker{collector: up.collector(server, &archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}, nil)}
	w.ApplyExecutorLimits(time.Second, 1)
	out, err := w.collector.assets(t.Context(), scratch.RequestKey{Project: parallelProject}, "repo", up.names)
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
		{&scratch.RetryAfterError{ResumeAt: time.Now()}, "UPSTREAM_PAUSED"}, {&scratch.Failure{}, "UPSTREAM_UNAVAILABLE"},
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
	attempt := scratch.RequestAttempt{RunID: run, ProjectID: workerProject, EndpointKind: archive.EndpointMetadata, TargetIdentifier: "metadata", RequestedAt: time.Now(), ResponseBytes: new(int64(17)), HTTPStatus: new(int16(200)), Succeeded: true}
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

type commentSchedule struct{ run func(context.Context) error }

func (commentSchedule) Type() api.TaskType { return api.CommentsPage }
func (h commentSchedule) Execute(ctx context.Context, _ api.Dispatch, _ executor.Progress) (executor.Result, error) {
	return executor.Result{ResultRef: "test"}, h.run(ctx)
}

func runCommentSchedule(t *testing.T, slots int, run func(context.Context, *executor.Workers) error) {
	t.Helper()
	workers := executor.NewWorkers(t.Context(), slots)
	finished := make(chan error, 1)
	h := commentSchedule{func(ctx context.Context) error {
		err := run(ctx, workers)
		finished <- err
		return err
	}}
	r := &executor.Runtime{Store: executor.NewMemoryStore(), Handlers: map[api.TaskType]executor.Handler{api.CommentsPage: h}}
	_, err := workers.Dispatch(t.Context(), r, api.Dispatch{DispatchID: "dispatch", TaskID: "task", AttemptID: "attempt", LeaseID: "lease", TaskType: string(api.CommentsPage), Payload: json.RawMessage(`{}`)})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case err = <-finished:
	case <-time.After(15 * time.Second):
		t.Fatal("timeout")
	}
	if err != nil {
		t.Fatal(err)
	}
	if err = workers.Shutdown(t.Context()); err != nil || workers.Active() != 0 {
		t.Fatal(err, workers.Active())
	}
}

func TestCommentSharedSlots(t *testing.T) {
	for _, slots := range []int{1, 4, 12} {
		var total, active, peak atomic.Int32
		ready := make(chan struct{})
		runCommentSchedule(t, slots, func(ctx context.Context, w *executor.Workers) error {
			return runMembers(ctx, api.CommentsPage, 500, func(ctx context.Context, i int) error {
				n := active.Add(1)
				defer active.Add(-1)
				for old := peak.Load(); old < n && !peak.CompareAndSwap(old, n); old = peak.Load() {
				}
				if w.Active() > slots {
					return errors.New("node over budget")
				}
				if i < min(slots, 8) {
					if n == int32(min(slots, 8)) {
						close(ready)
					}
					select {
					case <-ready:
					case <-ctx.Done():
						return ctx.Err()
					}
				}
				total.Add(1)
				return nil
			}, new(meter))

		})
		if int(peak.Load()) != min(slots, 8) || total.Load() != 500 {
			t.Fatal(peak.Load(), total.Load())
		}
	}
}

// 第九页启动才允许慢页返回，分别阻塞原派发位和借用位。
func TestCommentRefillBeforeSlowPage(t *testing.T) {
	for _, slow := range []int{0, 7} {
		t.Run(strconv.Itoa(slow+1), func(t *testing.T) {
			runCommentSchedule(t, 8, func(ctx context.Context, w *executor.Workers) error {
				ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
				defer cancel()
				ready, ninth := make(chan struct{}), make(chan struct{})
				var active, started, completed atomic.Int32
				err := runMembers(ctx, api.CommentsPage, 500, func(ctx context.Context, i int) error {
					if active.Add(1) > 8 || w.Active() > 8 {
						return errors.New("comment budget exceeded")
					}
					defer active.Add(-1)
					if i < 8 {
						if started.Add(1) == 8 {
							close(ready)
						}
						wait := ready
						if i == slow {
							wait = ninth
						}
						select {
						case <-wait:
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					if i == 8 {
						close(ninth)
					}
					completed.Add(1)
					return nil
				}, new(meter))
				if err == nil && (completed.Load() != 500 || w.Active() != 1) {
					return errors.New("incomplete batch or leaked slots")
				}
				return err
			})
		})
	}
}

func TestCommentRefillStopsOnFailure(t *testing.T) {
	runCommentSchedule(t, 4, func(ctx context.Context, w *executor.Workers) error {
		failed := errors.New("page failed")
		ready := make(chan struct{})
		var started, finished atomic.Int32
		err := runMembers(ctx, api.CommentsPage, 500, func(ctx context.Context, i int) error {
			defer finished.Add(1)
			if started.Add(1) == 4 {
				close(ready)
			}
			if i == 1 {
				<-ready
				return failed
			}
			<-ctx.Done()
			return ctx.Err()
		}, new(meter))
		if !errors.Is(err, failed) || started.Load() != 4 || finished.Load() != 4 || w.Active() != 1 {
			return errors.New("failure did not drain active pages")
		}
		return nil
	})
}

func TestParallelCommentResume(t *testing.T) {
	db, run, cfg, a, c := workerWithPorts(t)
	w := newTestWorker(db, cfg, a, c)
	var calls atomic.Int32
	w.discussionArchive = discussionFixture{savePage: func(page archive.CommentPage) (archive.PageResult, error) {
		calls.Add(1)
		return archive.PageResult{}, nil
	}}
	items := make([]d.BatchItem, 12)
	for i := range items {
		id := d.ProjectID(10000 + i)
		key := strconv.Itoa(i)
		items[i] = d.BatchItem{Key: key, Comments: &d.CommentsPayload{ProjectID: id, Stream: d.RootComments, PageSize: 40}}
		x := execution{w: w, run: run, source: run, member: key, kind: api.CommentsPage}
		if _, _, err := x.beginItem(t.Context(), id, key); err != nil {
			t.Fatal(err)
		}
		if err := x.stage(t.Context(), id, commentInput{Comments: archive.CommentPage{OperationID: x.commentOperation()}}); err != nil {
			t.Fatal(err)
		}
	}
	runCommentSchedule(t, 4, func(ctx context.Context, _ *executor.Workers) error {
		p := executor.Progress{DispatchID: run.String(), TaskID: uuid.NewString(), Save: func(executor.Result) error { return nil }}
		for range 2 {
			result, err := w.executeBatch(ctx, api.CommentsPage, items, p)
			if err != nil {

				return err
			}
			p.Previous = result
		}
		return nil
	})
	if int(calls.Load()) != len(items) {
		t.Fatal(calls.Load())
	}
	page, err := w.batchPage(t.Context(), d.ResultPage{}, run.String(), 0, len(items), false)
	if err != nil || len(page.Results) != len(items) {
		t.Fatal(err, len(page.Results))
	}
	for i, r := range page.Results {
		if r.Key != items[i].Key || r.Result == nil || r.Result.ProjectID != items[i].Comments.ProjectID {
			t.Fatal(i, r)
		}
	}
}
