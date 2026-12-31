package executorarchive_test

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	d "github.com/goplus/rescratch/api/executor"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	discovery "github.com/goplus/rescratch/internal/discovery"
	"github.com/goplus/rescratch/internal/executor"
	"github.com/goplus/rescratch/internal/executor/collect"
	"github.com/goplus/rescratch/internal/executor/handler"
	"github.com/goplus/rescratch/internal/executor/upstream"
	"github.com/goplus/rescratch/internal/testpostgres"
)

const executorAsset = "4e93aeb2c90fa41236c48d267cd5d4c5.svg"

type executionFixture struct {
	mirror                                     bool
	versions                                   sync.Map
	db                                         *sql.DB
	runtime                                    *executor.Runtime
	worker                                     *collect.Worker
	reader                                     archiveapi.Client
	handler                                    http.Handler
	noModified, hidden, failMiddle, failSource atomic.Bool
	available                                  atomic.Bool
	authorStatus, authorCalls                  atomic.Int32
	modified                                   atomic.Bool
	dropPublish                                atomic.Bool
	dropPage                                   atomic.Bool
	downloads                                  atomic.Int32
	requests                                   atomic.Int32
}

func newExecutionFixture(t *testing.T) *executionFixture {
	t.Helper()
	return newExecutionFixtureMode(t, false)
}

type mirrorBackend struct{ archive.Backend }

func (mirrorBackend) MirrorEnabled() bool                       { return true }
func (f fixtureObjects) MirrorEnabled() bool                    { return f.mirror }
func (f fixtureObjects) ImageURL(string, int64) (string, error) { return "", fs.ErrNotExist }

func newExecutionFixtureMode(t *testing.T, mirror bool) *executionFixture {
	t.Helper()
	f := &executionFixture{mirror: mirror, db: testpostgres.New(t, "../../../migrations")}
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if mirror {
		backend = mirrorBackend{backend}
	}
	objects := storage.NewObjects(f.db, backend)
	t.Cleanup(func() { objects.Close() })
	h, err := archivehttp.NewArchive(storage.NewWorkCatalog(f.db, objects), objects, storage.Works{DB: f.db}, fixtureObjects{f}, "publisher", "reader")
	if err != nil {
		t.Fatal(err)
	}
	f.handler = h
	archive := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, archiveapi.WorksPath) || r.URL.Path == archiveapi.CurrentVersionsPath {
			if strings.HasSuffix(r.URL.Path, "/publish") && f.dropPublish.Swap(false) {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, r)
				if rec.Code != 200 {
					t.Errorf("publish returned %d", rec.Code)
				}
				w.WriteHeader(503)
				return
			}
			h.ServeHTTP(w, r)
			return
		}
		if strings.HasSuffix(r.URL.Path, "/author") {
			f.authorCalls.Add(1)
			if status := f.authorStatus.Load(); status != 0 {
				http.Error(w, "author error", int(status))
				return
			}
		}
		if f.failMiddle.Load() && r.Method == "PUT" && strings.Contains(r.URL.Path, "/publications/") && strings.HasSuffix(r.URL.Path, "-102") {
			http.Error(w, "unavailable", 503)
			return
		}
		// 确认远端已经提交，再丢弃响应，覆盖未知提交结果的恢复路径。
		if r.Method == "PUT" && strings.Contains(r.URL.Path, "/publications/") && f.dropPublish.Swap(false) ||
			r.Method == "POST" && strings.HasSuffix(r.URL.Path, "/comments") && f.dropPage.Swap(false) {
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, r)
			if rec.Code != 200 && rec.Code != 201 {
				t.Errorf("远端未成功提交 %d %s", rec.Code, rec.Body)
			}
			http.Error(w, "unavailable", 503)
			return
		}
		h.ServeHTTP(w, r)
	}))
	t.Cleanup(archive.Close)
	client := archive.Client()
	client.Transport = collect.ArchiveTransport{Base: client.Transport}
	repos := archiveapi.RepositoryClient{BaseURL: archive.URL, Client: client, Token: "publisher", MaxObjectBytes: 1 << 20}
	f.reader = archiveapi.Client{Repository: repos}
	f.reader.Repository.Token = "reader"
	source := scratchFixture(t, "project-a.json")
	asset := scratchFixture(t, "assets/"+executorAsset)
	var thumb bytes.Buffer
	if err := png.Encode(&thumb, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	scratch := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		f.requests.Add(1)
		switch r.URL.Path {
		case "/meta/101":
			if f.noModified.Load() {
				fmt.Fprint(w, `{"id":101,"public":true,"project_token":"test","author":{"id":22,"username":"creator"},"stats":{"views":33}}`)
				return
			}
			day := 2
			if f.modified.Load() {
				day++
			}
			fmt.Fprintf(w, `{"id":101,"public":true,"project_token":"DO_NOT_STORE","author":{"id":22,"username":"creator","profile":{"images":{"90x90":"https://cdn2.scratch.mit.edu/get_image/user/22_90x90.png"}}},"history":{"modified":"2026-01-%02dT00:00:00Z"},"stats":{"views":33,"loves":7,"favorites":0}}`, day)
		case "/meta/102":
			http.NotFound(w, r)
		case "/meta/103":
			if f.failMiddle.Load() {
				fmt.Fprint(w, `{"id":103,"public":true,"stats":{"views":12}}`)
				return
			}
			w.WriteHeader(503)
		case "/source/101":
			f.downloads.Add(1)
			if f.failSource.Swap(false) {
				w.WriteHeader(503)
				return
			}
			_, _ = w.Write(source)
		case "/thumb/101_480x360.png", "/get_image/user/22_90x90.png":
			_, _ = w.Write(thumb.Bytes())
		case "/asset/" + executorAsset + "/get/", "/backup/" + executorAsset + "/get/":
			if f.available.Load() {
				_, _ = w.Write(asset)
			} else {
				http.NotFound(w, r)
			}
		case "/users/creator/projects/101/comments":
			if r.URL.Query().Get("limit") != "40" {
				t.Error("分页大小错误")
			}
			if f.hidden.Load() {
				fmt.Fprint(w, `[{"id":42,"visibility":"hidden"}]`)
				return
			}
			offset, _ := strconv.Atoi(r.URL.Query().Get("offset"))
			items := make([]any, 0)
			for i := offset; i < min(83, offset+40); i++ {
				items = append(items, map[string]any{"id": 999 - i, "author": map[string]any{"id": 21, "username": "reader"}, "visibility": "visible", "content": "hello", "datetime_created": "2026-01-02T01:00:00Z"})
			}
			_ = json.NewEncoder(w).Encode(items)
		default:
			t.Errorf("意外请求 %q", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	t.Cleanup(scratch.Close)
	f.worker = collect.NewWorker(f.db, upstream.Config{Client: scratch.Client(), Gate: upstreamGate(t), Attempts: 1, MaxBytes: 1 << 20,
		Endpoints: upstream.Endpoints{ProjectHost: "127.0.0.1", Metadata: scratch.URL + "/meta", Project: scratch.URL + "/source",
			Asset: scratch.URL + "/asset", Backup: scratch.URL + "/backup", Thumbnail: scratch.URL + "/thumb"}}, repos, archiveapi.Client{Repository: repos})
	f.runtime = &executor.Runtime{Store: &executor.PostgresStore{DB: f.db, ExecutorID: "node"}, Handlers: handler.Registry(f.worker.Operations())}
	return f
}

func operationDispatch(kind api.TaskType, input any) api.Dispatch {
	raw, err := json.Marshal(input)
	if err != nil {
		panic(err)
	}
	return api.Dispatch{DispatchID: uuid.NewString(), TaskID: uuid.NewString(), AttemptID: uuid.NewString(), SessionID: uuid.NewString(),
		LeaseID: uuid.NewString(), LeaseExpiresAt: new(time.Now().Add(time.Minute)), TaskType: string(kind), Payload: raw}
}

func (f *executionFixture) execute(t *testing.T, request api.Dispatch, state executor.RunState) executor.Run {
	t.Helper()
	r, err := f.runtime.Execute(t.Context(), request)
	if err != nil || r.State != state || r.Result.ActualDurationMS == nil || len(r.Result.ActualUsage) != 4 {
		t.Fatalf("执行 %s 得到 %+v %v", request.TaskType, r, err)
	}
	if state == executor.RunSucceeded && (r.Result.ResultRef == "" || r.CheckpointVersion == 0) {
		t.Fatal("未返回明细或保存断点", r)
	}
	var requests, download int64
	err = f.db.QueryRow(`SELECT count(*),coalesce(sum(response_bytes),0) FROM sync.request_attempts WHERE run_id=$1`, request.DispatchID).Scan(&requests, &download)
	if err != nil || r.Result.ActualUsage[api.HTTPRequests] != requests || r.Result.ActualUsage[api.DownloadBytes] != download {
		t.Fatal("用量与审计不符", r.Result, err)
	}
	before := f.requests.Load()
	replay, err := f.runtime.Execute(t.Context(), request)
	if err != nil || replay.Sequence != r.Sequence || replay.Result.ResultRef != r.Result.ResultRef || f.requests.Load() != before {
		t.Fatal("重复执行", replay, err)
	}
	return r
}

func (f *executionFixture) result(t *testing.T, r executor.Run, after int64, limit int) d.ResultPage {
	t.Helper()
	page, err := f.worker.ResultPage(t.Context(), r, after, limit)
	if err != nil || string(page.TaskID) != r.TaskID {
		t.Fatal(page, err)
	}
	return page
}

func attempt(request api.Dispatch, prev executor.Run) api.Dispatch {
	request.DispatchID, request.AttemptID, request.LeaseID = uuid.NewString(), uuid.NewString(), uuid.NewString()
	request.Checkpoint, request.CheckpointVersion = prev.Checkpoint, prev.CheckpointVersion
	return request
}

func TestMirrorMetadataSkipsAvatar(t *testing.T) {
	f := newExecutionFixtureMode(t, true)
	r := f.execute(t, operationDispatch(api.ProjectMetadata, d.MetadataPayload{CollectAvatar: true, ProjectIDs: []d.ProjectID{101}}), executor.RunSucceeded)
	item := f.result(t, r, 0, 1).Items[0]
	if item.Outcome != d.OutcomeSaved || item.Avatar != nil || f.authorCalls.Load() != 0 || r.Result.ActualUsage[api.HTTPRequests] != 1 {
		t.Fatal(item, r.Result.ActualUsage, f.authorCalls.Load())
	}
	var username string
	if err := f.db.QueryRow("SELECT username FROM mirror.users WHERE user_id=22").Scan(&username); err != nil || username != "creator" {
		t.Fatal(username, err)
	}
}

func TestAvatarMaterial(t *testing.T) {
	f := newExecutionFixture(t)
	metadata := func(enabled bool) *d.AvatarPayload {
		r := f.execute(t, operationDispatch(api.ProjectMetadata, d.MetadataPayload{CollectAvatar: enabled, ProjectIDs: []d.ProjectID{101}}), executor.RunSucceeded)
		if r.Result.ActualUsage[api.HTTPRequests] != 1 {
			t.Fatal("metadata downloaded avatar")
		}
		item := f.result(t, r, 0, 1).Items[0]
		if item.Outcome != d.OutcomeSaved || item.ReceiptRef == nil {
			t.Fatal(item)
		}
		return item.Avatar
	}
	if metadata(false) != nil || f.authorCalls.Load() != 0 {
		t.Fatal("author request without archive tracking")
	}
	f.authorStatus.Store(http.StatusBadRequest)
	if metadata(true) != nil || f.authorCalls.Load() != 1 {
		t.Fatal("permanent error scheduled an avatar")
	}
	f.authorStatus.Store(http.StatusServiceUnavailable)
	a := metadata(true)
	f.authorStatus.Store(0)
	if a == nil || a.UserID != 22 || a.ProjectID != 101 || a.Username != "creator" {
		t.Fatal(a)
	}
	backfill, err := os.ReadFile("../../../scripts/backfill-author-avatars.sql")
	if err != nil {
		t.Fatal(err)
	}
	checkBackfill := func(want int64) {
		t.Helper()
		tx, err := f.db.Begin()
		if err != nil {
			t.Fatal(err)
		}
		defer tx.Rollback()
		for _, count := range []int64{want, 0} {
			res, err := tx.Exec(string(backfill))
			if err != nil {
				t.Fatal(err)
			}
			if n, err := res.RowsAffected(); err != nil || n != count {
				t.Fatal(n, err)
			}
		}
	}
	if observed := metadata(true); observed == nil || *observed != *a {
		t.Fatal(observed)
	}
	checkBackfill(1)
	f.authorStatus.Store(http.StatusBadRequest)
	failed := f.execute(t, operationDispatch(api.AssetCollect, d.AssetCollectPayload{Kind: d.AssetAvatar, Avatar: a}), executor.RunFailed)
	if failed.Result.ActualUsage[api.HTTPRequests] != 0 || failed.Result.ResultRef != "" {
		t.Fatal("failed author lookup downloaded an avatar or published a result", failed.Result)
	}
	f.authorStatus.Store(0)
	for _, want := range []int64{1, 0} {
		r := f.execute(t, operationDispatch(api.AssetCollect, d.AssetCollectPayload{Kind: d.AssetAvatar, Avatar: a}), executor.RunSucceeded)
		result := f.result(t, r, 0, 1).Collection
		if result.AvatarUserID != 22 || result.Receipt == nil || r.Result.ActualUsage[api.HTTPRequests] != want {
			t.Fatal(result, r.Result)
		}
	}
	checkBackfill(0)
	if metadata(true) != nil {
		t.Fatal("already stored avatar requested again")
	}
}

func TestExecutorOperations(t *testing.T) {
	f := newExecutionFixture(t)
	ctx := t.Context()
	meta := operationDispatch(api.ProjectMetadata, d.MetadataPayload{Range: &d.IDRange{Low: 101, High: 103}})
	r := f.execute(t, meta, executor.RunSucceeded)
	if r.Result.ActualUsage[api.UploadBytes] == 0 || r.Result.ActualUsage[api.HTTPRequests] != 3 {
		t.Fatal("计量异常", r.Result)
	}
	page := f.result(t, r, 0, 2)
	if len(page.Items) != 2 || page.NextCursor == nil || *page.NextCursor != "102" || page.Items[1].Outcome != d.OutcomeInaccessible {
		t.Fatal(page)
	}
	first := page.Items[0]
	if first.IndexedNew == nil || !*first.IndexedNew || first.Snapshot == nil || *first.Snapshot.Views != 33 || *first.Snapshot.Favorites != 0 || first.ObservationRef == nil {
		t.Fatal(first)
	}
	if tail := f.result(t, r, 102, 2); len(tail.Items) != 1 || tail.NextCursor != nil || tail.Items[0].Outcome != d.OutcomeUnknown {
		t.Fatal(tail)
	}
	state, err := f.reader.State(ctx, 101)
	if err != nil || !state.Exists || state.Current != nil || state.RawMetadata != nil {
		t.Fatal(state, err)
	}
	work := archiveapi.WorkClient{RepositoryClient: f.reader.Repository}
	snapshot, err := work.LatestMetadata(ctx, 101)
	if err != nil || snapshot.ID != 101 || snapshot.Stats.Views == nil || *snapshot.Stats.Views != 33 || snapshot.Author.Username == nil || *snapshot.Author.Username != "creator" {
		t.Fatal(snapshot, err)
	}
	archive := operationDispatch(api.ProjectArchive, d.ArchivePayload{ProjectID: 101, VersionKey: d.VersionKey("obs:" + *first.ObservationRef)})
	f.modified.Store(true)
	if failed := f.execute(t, archive, executor.RunFailed); failed.ErrorCode != "OBSERVATION_CHANGED" || failed.RetryAt != nil {
		t.Fatal(failed)
	}
	f.modified.Store(false)
	archive = operationDispatch(api.ProjectArchive, d.ArchivePayload{ProjectID: 101, VersionKey: d.VersionKey("obs:" + *first.ObservationRef)})
	f.dropPublish.Store(true)
	failed := f.execute(t, archive, executor.RunFailed)
	if failed.RetryAt == nil || f.downloads.Load() != 1 {
		t.Fatal(failed)
	}
	r = f.execute(t, attempt(archive, failed), executor.RunSucceeded)
	if r.Result.ActualUsage[api.HTTPRequests] != 0 || f.downloads.Load() != 1 {
		t.Fatal("重放发布再次下载了源码")
	}
	a := f.result(t, r, 0, 1).Collection.Archive
	if a == nil || a.Complete || len(a.Missing) != 1 || a.Missing[0] != executorAsset || a.Errors[executorAsset] != d.RepairMissing {
		t.Fatal(a)
	}
	repair := d.RepairPayload{ProjectID: 101, VersionKey: d.VersionKey(a.Version), AssetMD5Ext: executorAsset}
	r = f.execute(t, operationDispatch(api.AssetRepair, repair), executor.RunSucceeded)
	missing := f.result(t, r, 0, 1).Collection
	if missing.Repair == nil || *missing.Repair.Verified || missing.Repair.Reason != d.RepairMissing || missing.Receipt != nil {
		t.Fatal(missing)
	}
	f.available.Store(true)
	r = f.execute(t, operationDispatch(api.AssetCollect, d.AssetCollectPayload{Kind: d.AssetProject, Project: &repair}), executor.RunSucceeded)
	repaired := f.result(t, r, 0, 1).Collection
	if !*repaired.Repair.Verified || repaired.Receipt == nil {
		t.Fatal(repaired)
	}
	states, err := f.reader.CurrentVersions(ctx, []int64{101})
	if err != nil || len(states) != 1 {
		t.Fatal(states, err)
	}
	state = states[0]
	if err != nil || !state.Current.Complete || state.Current.VersionID != string(a.Version) {
		t.Fatal(state, err)
	}
	reuse := operationDispatch(api.ProjectArchive, d.ArchivePayload{ProjectID: 101, VersionKey: d.VersionKey(a.Version)})
	f.execute(t, reuse, executor.RunSucceeded)
	if f.downloads.Load() != 1 {
		t.Fatal("源码未复用")
	}
	bad := operationDispatch(api.ProjectArchive, d.ArchivePayload{ProjectID: 101, VersionKey: d.VersionKey(strings.Repeat("a", 64))})
	if r := f.execute(t, bad, executor.RunFailed); r.ErrorCode != "VERSION_CHANGED" {
		t.Fatal(r)
	}
	p := d.CommentsPayload{ProjectID: 101, PageSize: 40, Stream: d.RootComments}
	f.dropPage.Store(true)
	for i, n := range []d.Count{40, 40, 3} {
		request := operationDispatch(api.CommentsPage, p)
		if i == 0 {
			failed = f.execute(t, request, executor.RunFailed)
			request = attempt(request, failed)
		}
		r = f.execute(t, request, executor.RunSucceeded)
		c := f.result(t, r, 0, 1).Collection.Comments
		if c == nil || c.Added != n || c.Read != n || c.Finished != (i == 2) || (c.Next == nil) != c.Finished {
			t.Fatal(i, c)
		}
		if i == 0 && r.Result.ActualUsage[api.HTTPRequests] != 0 {
			t.Fatal("恢复评论时未使用原始页")
		}
		p.Cursor = c.Next
	}
	p.StopAtCommentID = new(d.CommentID(995))
	r = f.execute(t, operationDispatch(api.CommentsPage, p), executor.RunSucceeded)
	if c := f.result(t, r, 0, 1).Collection.Comments; c.Stop != "boundary" || c.Read != 5 || c.Duplicate != 5 || !c.Finished {
		t.Fatal(c)
	}
	p.Cursor = new(d.Cursor("roots/102/995/40"))
	if r = f.execute(t, operationDispatch(api.CommentsPage, p), executor.RunFailed); r.ErrorCode != "INVALID_COMMENT_CURSOR" {
		t.Fatal(r)
	}
	var count int
	if err = f.db.QueryRow(`SELECT count(*) FROM mirror.comments`).Scan(&count); err != nil || count != 83 {
		t.Fatal(count, err)
	}
}

func TestExecutorPartialSaveAndHiddenPage(t *testing.T) {
	f := newExecutionFixture(t)
	f.worker.Checkers = 2
	f.worker.ApplyExecutorLimits(time.Minute, 8)
	f.failMiddle.Store(true)
	r := f.execute(t, operationDispatch(api.ProjectMetadata, d.MetadataPayload{ProjectIDs: []d.ProjectID{101, 102, 103}}), executor.RunSucceeded)
	items := f.result(t, r, 0, 3).Items
	if len(items) != 3 || items[0].Outcome != d.OutcomeSaved || items[1].Outcome != d.OutcomeSaveFailed || items[1].ErrorCode == nil || items[2].Outcome != d.OutcomeSaved {
		t.Fatal(items)
	}
	f.hidden.Store(true)
	r = f.execute(t, operationDispatch(api.CommentsPage, d.CommentsPayload{ProjectID: 101, Stream: d.RootComments, PageSize: 40}), executor.RunSucceeded)
	page := f.result(t, r, 0, 1).Collection.Comments
	if page.Head != nil || page.Skipped != 1 || page.Read != 1 {
		t.Fatal(page)
	}
	cp, err := (discovery.CommentsCheckpoint{}).Advance(commentPageIn(*page))
	if err != nil || !cp.Finished || cp.CoveredAt == nil {
		t.Fatal(cp, err)
	}
}

func TestExecutorArchiveWithoutModifiedAndRetry(t *testing.T) {
	f := newExecutionFixture(t)
	f.noModified.Store(true)
	meta := f.execute(t, operationDispatch(api.ProjectMetadata, d.MetadataPayload{ProjectIDs: []d.ProjectID{101}}), executor.RunSucceeded)
	item := f.result(t, meta, 0, 1).Items[0]
	if item.ModifiedAt != nil || item.ObservationRef == nil {
		t.Fatal(item)
	}
	req := operationDispatch(api.ProjectArchive, d.ArchivePayload{ProjectID: 101, VersionKey: d.VersionKey("obs:" + *item.ObservationRef)})
	f.failSource.Store(true)
	failed := f.execute(t, req, executor.RunFailed)
	r := f.execute(t, attempt(req, failed), executor.RunSucceeded)
	var revision int64
	var modified sql.NullTime
	err := f.db.QueryRow("SELECT revision,modified_at FROM archive.projects WHERE project_id=101").Scan(&revision, &modified)
	receipt := f.result(t, r, 0, 1).Collection.Receipt
	if err != nil || revision != 1 || modified.Valid || receipt == nil || *receipt != "work/101/1" || f.downloads.Load() != 2 {
		t.Fatal(revision, modified, receipt, err, r.Result)
	}
}

type fixtureVersion struct {
	id      int64
	version string
}

type fixtureObjects struct {
	*executionFixture
}

func (f fixtureObjects) Asset(ctx context.Context, name string, fetch bool) error {
	if name != executorAsset || !f.available.Load() {
		return fs.ErrNotExist
	}
	return nil
}
func (f fixtureObjects) PrepareSource(context.Context, int64, archiveapi.SourceIntent) (archiveapi.UploadGrant, error) {
	return archiveapi.UploadGrant{State: "stored"}, nil
}
func (f fixtureObjects) StoreSource(ctx context.Context, id int64, in archiveapi.WorkCommit) error {
	f.versions.Store(fixtureVersion{id, in.Version}, archiveapi.WorkVersion{Version: in.Version, Size: in.Size, Format: in.Format})
	return nil
}

func (f fixtureObjects) Versions(ctx context.Context, id int64, marker string) (archiveapi.VersionPage, error) {
	var page archiveapi.VersionPage
	f.versions.Range(func(key, value any) bool {
		k := key.(fixtureVersion)
		if k.id == id {
			page.Versions = append(page.Versions, value.(archiveapi.WorkVersion))
		}
		return true
	})
	return page, nil
}
func (f fixtureObjects) AssetFiles(context.Context, []string) (map[string]archiveapi.WorkFile, error) {
	return nil, fs.ErrNotExist
}
func (f fixtureObjects) Download(context.Context, int64, string) (archiveapi.WorkFile, error) {
	return archiveapi.WorkFile{}, fs.ErrNotExist
}
func TestMetadataSaveOnlyAfterLostReceipt(t *testing.T) {
	f := newExecutionFixture(t)
	f.dropPublish.Store(true)
	submit := func(id d.ProjectID, ref *d.RecoveryRef) d.MetadataResult {
		r := f.execute(t, operationDispatch(api.ProjectMetadata, d.MetadataPayload{CollectAvatar: true, ProjectIDs: []d.ProjectID{id}, RecoveryRef: ref}), executor.RunSucceeded)
		return f.result(t, r, 0, 1).Items[0]
	}
	first := submit(101, nil)
	if first.Outcome != d.OutcomeSaveFailed || first.RecoveryRef == nil {
		t.Fatalf("missing recovery evidence: %+v", first)
	}
	// 恢复引用是执行器的不透明值，不能要求调用方了解它的编码。
	if _, err := f.db.Exec(`UPDATE sync.collection_run_results
		SET result_detail=jsonb_set(result_detail, '{RecoveryRef}', '"opaque-recovery-reference"')
		WHERE project_id=101 AND outcome='save_failed'`); err != nil {
		t.Fatal(err)
	}
	first.RecoveryRef = new(d.RecoveryRef("opaque-recovery-reference"))
	before := f.requests.Load()
	recovered := submit(101, first.RecoveryRef)
	if recovered.Avatar == nil || *recovered.Avatar != (d.AvatarPayload{ProjectID: 101, UserID: 22, Username: "creator"}) {
		t.Fatal("missing avatar after recovery", recovered.Avatar)
	}
	if recovered.Outcome != d.OutcomeSaved || recovered.RecoveryRef != nil || !recovered.ObservedAt.Equal(*first.ObservedAt) || *recovered.ObservationRef != *first.ObservationRef || f.requests.Load() != before {
		t.Fatal(recovered, f.requests.Load()-before)
	}
	var count int
	if err := f.db.QueryRow("SELECT count(*) FROM mirror.observations WHERE project_id=101").Scan(&count); err != nil || count != 1 {
		t.Fatal(count, err)
	}
	for _, id := range []d.ProjectID{102, 101} {
		if id == 101 {
			if _, err := f.db.Exec("UPDATE sync.collection_run_results SET stage_input=NULL WHERE project_id=101"); err != nil {
				t.Fatal(err)
			}
		}
		item := submit(id, first.RecoveryRef)
		if item.Outcome != d.OutcomeUnknown || item.ErrorCode == nil || *item.ErrorCode != "RECOVERY_UNAVAILABLE" || item.RecoveryRef != nil || f.requests.Load() != before {
			t.Fatal(item)
		}
	}
}

func commentPageIn(p d.CommentPage) discovery.CommentPage {
	out := discovery.CommentPage{SampledAt: p.SampledAt, Read: discovery.Count(p.Read), Added: discovery.Count(p.Added), Duplicate: discovery.Count(p.Duplicate), Skipped: discovery.Count(p.Skipped), Finished: p.Finished, Stop: p.Stop}
	if p.Head != nil {
		head := discovery.CommentID(*p.Head)
		out.Head = &head
	}
	if p.Next != nil {
		next := discovery.Cursor(*p.Next)
		out.Next = &next
	}
	return out
}

func TestDispatchPublicationAndPageRecovery(t *testing.T) {
	f := newExecutionFixture(t)
	r := f.execute(t, operationDispatch(api.ProjectMetadata, d.MetadataPayload{ProjectIDs: []d.ProjectID{101, 102}}), executor.RunSucceeded)
	meta := f.result(t, r, 0, 2).Items
	if meta[0].Usage == nil || meta[0].Usage.Requests != 1 {
		t.Fatal(meta)
	}
	a := operationDispatch(api.ProjectArchive, d.BatchPayload{Batch: []d.BatchItem{
		{Key: "gone", Archive: &d.ArchivePayload{ProjectID: 102, VersionKey: "obs:unavailable"}},
		{Key: "ok", Archive: &d.ArchivePayload{ProjectID: 101, VersionKey: d.VersionKey("obs:" + *meta[0].ObservationRef)}},
	}})
	f.dropPublish.Store(true)
	fail := f.execute(t, a, executor.RunFailed)
	saved := f.execute(t, attempt(a, fail), executor.RunSucceeded)
	states, err := f.reader.CurrentVersions(t.Context(), []int64{101, 102})
	if err != nil || len(states) != 2 || states[0].Current == nil || states[1].Current != nil {
		t.Fatal(states, err)
	}
	page := f.result(t, saved, 0, 2)
	if len(page.Results) != 2 || page.Results[0].ErrorCode == "" || page.Results[1].Result == nil || page.Results[1].Result.Archive == nil || f.downloads.Load() != 1 {
		t.Fatal(page, f.downloads.Load())
	}
	comments := operationDispatch(api.CommentsPage, d.BatchPayload{Batch: []d.BatchItem{
		{Key: "one", Comments: &d.CommentsPayload{ProjectID: 101, PageSize: 40, Stream: d.RootComments}},
		{Key: "two", Comments: &d.CommentsPayload{ProjectID: 102, PageSize: 40, Stream: d.RootComments}},
	}})
	f.dropPage.Store(true)
	fail = f.execute(t, comments, executor.RunFailed)
	if fail.Result.ActualUsage[api.HTTPRequests] != 3 {
		t.Fatal("第一项待确认不应阻塞第二项", fail.Result)
	}
	for range 2 {
		f.dropPage.Store(true)
		fail = f.execute(t, attempt(comments, fail), executor.RunFailed)
		if fail.Result.ActualUsage[api.HTTPRequests] != 0 || fail.Report().ResultRef == "" {
			t.Fatal(fail.Report())
		}
	}
	partial := f.result(t, fail, 0, 1)
	if len(partial.Results) != 1 || partial.Results[0].ErrorCode != "PUBLICATION_PENDING" || partial.NextCursor == nil {
		t.Fatal(partial)
	}
	saved = f.execute(t, attempt(comments, fail), executor.RunSucceeded)
	if old := f.result(t, fail, 0, 2); len(old.Results) != 2 || old.Results[0].ErrorCode != "PUBLICATION_PENDING" {
		t.Fatal(old)
	}
	page = f.result(t, saved, 0, 2)
	if len(page.Results) != 2 || page.Results[0].Result == nil || page.Results[0].Result.Comments.Added != 40 || page.Results[0].Result.Comments.Next == nil || page.Results[1].ErrorCode == "" || saved.Result.ActualUsage[api.HTTPRequests] != 0 {
		t.Fatal(page, saved.Result)
	}
}
func (f fixtureObjects) Sources(ctx context.Context, rows []archiveapi.Work) (map[int64]bool, error) {
	present := map[int64]bool{}
	for _, row := range rows {
		present[row.ID] = row.Version != ""
	}
	return present, nil
}
func (f fixtureObjects) References(ctx context.Context, row archiveapi.Work, name string) (bool, error) {
	return name == executorAsset, nil
}
func TestWorksRejectOldPublication(t *testing.T) {
	f := newExecutionFixture(t)
	ctx := t.Context()
	c := archiveapi.WorkClient{RepositoryClient: f.reader.Repository}
	if _, err := c.Ensure(ctx, 1); err == nil {
		t.Fatal("reader created work")
	}
	c.Token = "publisher"
	for _, url := range []string{"/internal/v1/repos/scratch-1/operations/old", "/internal/v1/catalog/projects/1/publications/old"} {
		resp, err := c.ServiceRequest(ctx, "PUT", url, "application/json", "", []byte(`{"result":"ok"}`))
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != 400 && resp.StatusCode != 404 && resp.StatusCode != 405 {
			t.Fatal(resp.StatusCode)
		}
	}
}
