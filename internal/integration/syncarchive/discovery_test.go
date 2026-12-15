package syncarchive_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"path"
	"sync/atomic"
	"testing"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	syncapi "github.com/goplus/rescratch/api/sync"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/sync/collect"
	"github.com/goplus/rescratch/internal/sync/http"
	"github.com/goplus/rescratch/internal/sync/upstream"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestWorkerArchivesNewProjectsAndReusesSharedAsset(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	snapshots := storage.NewSnapshots(db)
	backend, err := blob.OpenLocal(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(snapshots, backend)
	defer objects.Close()
	const token = "test-archive-token"
	handler, err := archivehttp.NewHandler(storage.NewCatalog(db, objects), objects, token, "", nil)
	if err != nil {
		t.Fatal(err)
	}
	archive := httptest.NewTLSServer(handler)
	defer archive.Close()
	repos := archiveapi.RepositoryClient{Client: archive.Client(), BaseURL: archive.URL, Token: token, MaxObjectBytes: 1 << 20}
	projects := archiveapi.Client{Repository: repos}

	const sharedName = "4e93aeb2c90fa41236c48d267cd5d4c5.svg"
	const extraName = "06a600e3d8e11ec87866a9ef6ed58479.svg"
	shared := scratchFixture(t, "assets/"+sharedName)
	extra := scratchFixture(t, "assets/"+extraName)
	sourceA := scratchFixture(t, "project-a.json")
	sourceB := scratchFixture(t, "project-b.json")
	var thumb bytes.Buffer
	if err := png.Encode(&thumb, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	var sharedDownloads atomic.Int32
	fixtureServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/meta/101", "/meta/102":
			fmt.Fprintf(w, `{"id":%s,"public":true,"author":{"id":22,"username":"creator"},"history":{"modified":"2026-01-02T00:00:00Z"}}`, path.Base(r.URL.Path))
		case "/users/creator":
			fmt.Fprint(w, `{"id":22,"profile":{"bio":"sample","images":{"90x90":"https://cdn2.scratch.mit.edu/get_image/user/22_90x90.png"}}}`)
		case "/get_image/user/22_90x90.png":
			_, _ = w.Write(thumb.Bytes())
		case "/users/creator/projects/101/comments":
			if r.URL.Query().Get("offset") == "0" {
				fmt.Fprint(w, `[{"id":501,"author":{"id":21,"username":"reader"},"visibility":"visible","content":"question","datetime_created":"2026-01-02T01:00:00Z"}]`)
			} else {
				fmt.Fprint(w, `[]`)
			}
		case "/users/creator/projects/101/comments/501/replies":
			if r.URL.Query().Get("offset") == "0" {
				fmt.Fprint(w, `[{"id":502,"parent_id":501,"commentee_id":21,"author":{"id":22,"username":"creator"},"visibility":"visible","content":"answer","datetime_created":"2026-01-02T01:01:00Z"}]`)
			} else {
				fmt.Fprint(w, `[]`)
			}
		case "/users/creator/projects/102/comments":
			w.WriteHeader(http.StatusServiceUnavailable)
		case "/meta/103":
			http.NotFound(w, r)
		case "/source/101":
			_, _ = w.Write(sourceA)
		case "/source/102":
			_, _ = w.Write(sourceB)
		case "/asset/" + sharedName + "/get/":
			sharedDownloads.Add(1)
			_, _ = w.Write(shared)
		case "/asset/" + extraName + "/get/":
			_, _ = w.Write(extra)
		case "/thumb/101_480x360.png", "/thumb/102_480x360.png":
			_, _ = w.Write(thumb.Bytes())
		default:
			t.Errorf("unexpected Scratch request %s", r.URL.Path)
			http.NotFound(w, r)
		}
	}))
	defer fixtureServer.Close()
	worker := collect.NewWorker(db, upstream.Config{
		Client: fixtureServer.Client(), Gate: upstreamGate(t), Attempts: 1, MaxBytes: 1 << 20,
		Endpoints: upstream.Endpoints{ProjectHost: "127.0.0.1", Metadata: fixtureServer.URL + "/meta", Project: fixtureServer.URL + "/source",
			Asset: fixtureServer.URL + "/asset", Backup: fixtureServer.URL + "/backup", Thumbnail: fixtureServer.URL + "/thumb"},
	}, repos, projects, time.Minute)
	const schedulerToken = "test-scheduler-token"
	syncHandler, err := synchttp.NewHandler(synchttp.Service{DB: db, Workers: 1, MaxProjects: 1, RPS: 1000}, schedulerToken, "")
	if err != nil {
		t.Fatal(err)
	}
	syncServer := httptest.NewTLSServer(syncHandler)
	defer syncServer.Close()
	runProject := func(id int64) archiveapi.Receipt {
		t.Helper()
		run, err := syncapi.Submit(ctx, syncServer.Client(), syncServer.URL, schedulerToken, syncapi.SubmitRequest{
			ClientRequestID: fmt.Sprintf("discover-%d", id), Source: "discovery", ProjectIDs: []int64{id},
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := worker.Run(ctx, run.RunID, 1, 1); err != nil {
			t.Fatal(err)
		}
		var receipt archiveapi.Receipt
		var raw []byte
		if err := db.QueryRowContext(ctx, "SELECT receipt_json FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2", run.RunID, id).Scan(&raw); err != nil {
			t.Fatal(err)
		}
		if err := json.Unmarshal(raw, &receipt); err != nil {
			t.Fatalf("project %d receipt: %s (%v)", id, raw, err)
		}
		return receipt
	}
	for _, id := range []int64{101, 102} {
		repo := storage.RepoID(id)
		state, err := projects.State(ctx, id)
		if err != nil || state.Exists || state.Head != nil || state.RepoID != repo {
			t.Fatalf("initial state of %s: %+v, %v", repo, state, err)
		}
		if _, err := snapshots.MainHead(ctx, repo); !errors.Is(err, storage.ErrRepoNotFound) {
			t.Fatalf("query created %s: %v", repo, err)
		}
		receipt := runProject(id)
		if receipt.ProjectID != id || receipt.RepoID != repo || receipt.Status != "complete" || receipt.CommitID == nil || receipt.FilesComplete == nil || !*receipt.FilesComplete {
			t.Fatalf("project %d publication: %+v", id, receipt)
		}
		state, err = projects.State(ctx, id)
		if err != nil || !state.Exists || state.Head == nil || *state.Head != *receipt.CommitID || state.Current == nil || state.Current.CommitID != *receipt.CommitID {
			t.Fatalf("published state of %s: %+v, %v", repo, state, err)
		}
		data, found, err := repos.Read(ctx, repo, objectOf(shared).SHA256)
		if err != nil || !found || !bytes.Equal(data, shared) {
			t.Fatalf("shared asset in %s: found=%v err=%v", repo, found, err)
		}
		if got := sharedDownloads.Load(); got != 1 {
			t.Fatalf("after %s: fetched shared asset %d times, want 1", repo, got)
		}
	}
	var complete, failed bool
	err = db.QueryRowContext(ctx, `SELECT
    EXISTS (SELECT 1 FROM mirror.comments c JOIN mirror.users u USING(user_id)
        WHERE c.project_id=101 AND c.comment_id=502 AND c.parent_id=501 AND c.reply_to_user_id=21 AND u.bio='sample' AND u.avatar_blob_id IS NOT NULL)
    AND EXISTS (SELECT 1 FROM sync.collection_run_results WHERE project_id=101 AND related_collection->'comments'->>'complete'='true'),
    EXISTS (SELECT 1 FROM sync.collection_run_results WHERE project_id=102 AND status='complete' AND related_collection->'comments'->>'complete'='false')`).Scan(&complete, &failed)
	if err != nil || !complete || !failed {
		t.Fatalf("discussion saved=%t, failure isolated=%t: %v", complete, failed, err)
	}
	var references, blobs int
	err = db.QueryRowContext(ctx, `SELECT count(*), count(DISTINCT blob_id)
 FROM mirror.repository_objects WHERE sha256 = $1 AND repo_id IN ($2, $3)`,
		objectOf(shared).SHA256, storage.RepoID(101), storage.RepoID(102)).Scan(&references, &blobs)
	if err != nil || references != 2 || blobs != 1 {
		t.Fatalf("shared asset: repository references=%d, distinct blobs=%d, err=%v", references, blobs, err)
	}
	receipt := runProject(103)
	if receipt.Status != "inaccessible" || receipt.CommitID != nil {
		t.Fatalf("missing upstream project: %+v", receipt)
	}
	if _, err := snapshots.MainHead(ctx, storage.RepoID(103)); !errors.Is(err, storage.ErrRepoNotFound) {
		t.Fatalf("missing upstream project created a repository: %v", err)
	}
}
