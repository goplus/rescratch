package executorarchive_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"image"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	archivehttp "github.com/goplus/rescratch/internal/archive/http"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
	"github.com/goplus/rescratch/internal/executor/collect"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestWorkerRecoversAcceptedPublication(t *testing.T) {
	for _, protocol := range []string{"https", "http"} {
		t.Run(protocol, func(t *testing.T) { testWorkerRecoversAcceptedPublication(t, protocol) })
	}
}

func testWorkerRecoversAcceptedPublication(t *testing.T, protocol string) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	const id = 382035329
	repo := storage.RepoID(id)
	dir := t.TempDir()
	backend, err := blob.OpenLocal(dir)
	if err != nil {
		t.Fatal(err)
	}
	objects := storage.NewObjects(storage.NewSnapshots(db), backend)
	defer objects.Close()
	svc := storage.NewCatalog(db, objects)
	const workerToken, importToken = "test-worker", "test-import"
	git, err := archivehttp.NewHandler(svc, objects, workerToken, importToken, []string{repo})
	if err != nil {
		t.Fatal(err)
	}
	var drop atomic.Bool
	var lostUpload atomic.Bool
	var required atomic.Bool
	source, err := os.ReadFile("../../../testdata/m1/scratch/project-a.json")
	if err != nil {
		t.Fatal(err)
	}
	sourceObject := "/objects/" + objectOf(source).SHA256
	drop.Store(true)
	lostUpload.Store(true)
	archive := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut && strings.HasSuffix(r.URL.Path, sourceObject) && lostUpload.CompareAndSwap(true, false) {
			// Storage acknowledged this upload, but the referenced object is missing at publish time.
			w.WriteHeader(http.StatusCreated)
			return
		}
		if r.Method == http.MethodPut && strings.Contains(r.URL.Path, "/publications/") && drop.Load() {
			response := httptest.NewRecorder()
			git.ServeHTTP(response, r)
			if response.Code == http.StatusConflict && strings.Contains(response.Body.String(), "OBJECT_REQUIRED") {
				required.Store(true)
				w.WriteHeader(response.Code)
				_, _ = w.Write(response.Body.Bytes())
				return
			}
			drop.Store(false)
			if response.Code != 201 {
				t.Errorf("first publication: %v, %s", response.Code, response.Body.String())
			}
			http.Error(w, "lost response", http.StatusBadGateway)
			return
		}
		git.ServeHTTP(w, r)
	}))
	if protocol == "http" {
		archive.Start()
	} else {
		archive.StartTLS()
	}
	defer archive.Close()
	const name = "4e93aeb2c90fa41236c48d267cd5d4c5.svg"
	asset, err := os.ReadFile("../../../testdata/m1/scratch/assets/" + name)
	if err != nil {
		t.Fatal(err)
	}
	var thumb bytes.Buffer
	if err := png.Encode(&thumb, image.NewRGBA(image.Rect(0, 0, 1, 1))); err != nil {
		t.Fatal(err)
	}
	var requestCount atomic.Int32
	scratchServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)
		switch r.URL.Path {
		case "/meta/382035329":
			fmt.Fprint(w, `{"id":382035329,"public":true,"project_token":"sensitive","history":{"modified":"2026-01-02T00:00:00Z"},"stats":{"views":42}}`)
		case "/source/382035329":
			_, _ = w.Write(source)
		case "/asset/" + name + "/get/":
			_, _ = w.Write(asset)
		case "/thumb/382035329_480x360.png":
			_, _ = w.Write(thumb.Bytes())
		default:
			t.Errorf("unexpected upstream %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer scratchServer.Close()
	newWorker := func(token string) *collect.Worker {
		client := archiveapi.RepositoryClient{Client: archive.Client(), BaseURL: archive.URL, Token: token, MaxObjectBytes: 1 << 20}
		return collect.NewWorker(db, scratch.Config{Client: scratchServer.Client(), Gate: upstreamGate(t), Attempts: 1, MaxBytes: 1 << 20,
			Endpoints: scratch.Endpoints{Metadata: scratchServer.URL + "/meta", Project: scratchServer.URL + "/source", ProjectHost: "127.0.0.1", Asset: scratchServer.URL + "/asset", Backup: scratchServer.URL + "/backup", Thumbnail: scratchServer.URL + "/thumb"}}, client, archiveapi.Client{Repository: client}, time.Minute)
	}
	submit := func() uuid.UUID {
		t.Helper()
		run := uuid.New()
		if _, err := db.ExecContext(ctx, `INSERT INTO sync.collection_runs(run_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count) VALUES($1,'test',1,'running',now(),1,1)`, run); err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(ctx, `INSERT INTO sync.collection_run_results(run_id,project_id,status) VALUES($1,$2,'pending')`, run, id); err != nil {
			t.Fatal(err)
		}
		return run
	}
	run := submit()
	if err := newWorker(workerToken).Run(ctx, run, 1, 1); err == nil {
		t.Fatal("expected lost response")
	}
	if !required.Load() {
		t.Fatal("Git Server did not request repair of the missing source")
	}
	var key, staged string
	err = db.QueryRowContext(ctx, `SELECT publication_id,request::text FROM sync.sync_commit_plans WHERE run_id=$1`, run).Scan(&key, &staged)
	if err != nil || strings.Contains(staged, "sensitive") {
		t.Fatalf("invalid saved request: %v", err)
	}
	var wire struct{ Snapshot map[string]json.RawMessage }
	if err := json.Unmarshal([]byte(staged), &wire); err != nil || string(wire.Snapshot["expectedHead"]) != "null" {
		t.Fatalf("first replace must include an explicit null expectedHead: %v", err)
	}
	accepted, err := svc.Receipt(ctx, "sync", key, id)
	if err != nil || accepted.CommitID == nil || accepted.HistoryID == nil {
		t.Fatalf("Git Server did not accept the original publication: %+v %v", accepted, err)
	}
	requests := requestCount.Load()
	if _, err := db.ExecContext(ctx, "UPDATE sync.collection_run_results SET retry_after=now() WHERE run_id=$1", run); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE sync.collection_run_results ADD CONSTRAINT fail_settlement CHECK(receipt_json IS NULL)`); err != nil {
		t.Fatal(err)
	}
	if err := newWorker(workerToken).Run(ctx, run, 1, 1); err == nil {
		t.Fatal("expected settlement failure")
	}
	if _, err := db.ExecContext(ctx, `ALTER TABLE sync.collection_run_results DROP CONSTRAINT fail_settlement`); err != nil {
		t.Fatal(err)
	}
	if err := newWorker(workerToken).Run(ctx, run, 1, 1); err != nil {
		t.Fatal(err)
	}
	var raw []byte
	var plans, observations, commits int
	err = db.QueryRowContext(ctx, `SELECT receipt_json,(SELECT count(*) FROM sync.sync_commit_plans),
 (SELECT count(*) FROM mirror.observations),(SELECT count(*) FROM mirror.repository_commits)
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2 AND status='complete' AND phase='publishing'`, run, id).Scan(&raw, &plans, &observations, &commits)
	var receipt archiveapi.Receipt
	if err != nil || json.Unmarshal(raw, &receipt) != nil || receipt.PublicationID != key || receipt.CommitID == nil || *receipt.CommitID != *accepted.CommitID || receipt.HistoryID == nil || *receipt.HistoryID != *accepted.HistoryID ||
		plans != 0 || observations != 1 || commits != 1 || requestCount.Load() != requests {
		t.Fatalf("invalid recovery: %+v counts=%d/%d/%d requests=%d/%d: %v", receipt, plans, observations, commits, requests, requestCount.Load(), err)
	}
	if err := newWorker(workerToken).Run(ctx, submit(), 1, 1); err != nil {
		t.Fatal(err)
	}
	if requestCount.Load() != requests+1 {
		t.Fatalf("unchanged project performed %d upstream requests", requestCount.Load()-requests)
	}
	if err := db.QueryRowContext(ctx, "SELECT count(*) FROM mirror.repository_commits").Scan(&commits); err != nil || commits != 1 {
		t.Fatalf("second run commits=%d: %v", commits, err)
	}
	t.Run("restore a missing archived thumbnail", func(t *testing.T) {
		before := requestCount.Load()
		var thumbKey string
		err := db.QueryRowContext(ctx, "SELECT object_key FROM mirror.blobs WHERE storage_sha256=$1", objectOf(thumb.Bytes()).SHA256).Scan(&thumbKey)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Remove(filepath.Join(dir, thumbKey)); err != nil {
			t.Fatal(err)
		}
		run := submit()
		if err := newWorker(workerToken).Run(ctx, run, 1, 1); err != nil {
			t.Fatal(err)
		}
		var status string
		err = db.QueryRowContext(ctx, "SELECT status FROM sync.collection_run_results WHERE run_id=$1 AND receipt_json IS NOT NULL", run).Scan(&status)
		if err != nil || status != "complete" || requestCount.Load() != before+2 {
			t.Fatalf("thumbnail recovery status=%q requests=%d: %v", status, requestCount.Load()-before, err)
		}
	})
	t.Run("repository outside import token scope", func(t *testing.T) {
		run := submit()
		if _, err := db.ExecContext(ctx, `INSERT INTO sync.collection_run_results(run_id,project_id,status) VALUES($1,1,'pending')`, run); err != nil {
			t.Fatal(err)
		}
		if err := newWorker(importToken).Run(ctx, run, 1, 1); err != nil {
			t.Fatal(err)
		}
		var denied, complete int
		err := db.QueryRowContext(ctx, `SELECT count(*) FILTER (WHERE project_id=1 AND error_code='PERMISSION_DENIED' AND receipt_json IS NULL),
 count(*) FILTER (WHERE status='complete' AND receipt_json IS NOT NULL) FROM sync.collection_run_results WHERE run_id=$1`, run).Scan(&denied, &complete)
		if err != nil || denied != 1 || complete != 1 {
			t.Fatalf("denied=%d complete=%d err=%v", denied, complete, err)
		}
	})

	// A legacy plan and a missing original must both leave the round able to finish.
	for _, code := range []string{"LEGACY_PUBLICATION_PLAN", "OBJECT_REQUIRED", "REF_CONFLICT"} {
		t.Run(code, func(t *testing.T) {
			run := submit()
			var p archiveapi.Publication
			if err := json.Unmarshal([]byte(staged), &p); err != nil {
				t.Fatal(err)
			}
			var key *string
			if code != "LEGACY_PUBLICATION_PLAN" {
				key = new(uuid.NewString())
				if code == "OBJECT_REQUIRED" {
					p.RawMetadata.SHA256 = strings.Repeat("a", 64)
				}
			}
			body, err := json.Marshal(p)
			if err != nil {
				t.Fatal(err)
			}
			if _, err = db.ExecContext(ctx, `INSERT INTO sync.sync_commit_plans(run_id,project_id,repo_id,operation_id,publication_id,request,publication) VALUES($1,$2,$3,'old-operation',$4,$5,'{}')`, run, id, repo, key, string(body)); err != nil {
				t.Fatal(err)
			}
			if err = newWorker(workerToken).Run(ctx, run, 1, 1); err != nil {
				t.Fatal(err)
			}
			var reason string
			err = db.QueryRowContext(ctx, `SELECT r.error_code FROM sync.collection_run_results r JOIN sync.sync_commit_plans p USING(run_id,project_id)
 WHERE r.run_id=$1 AND r.status='failed' AND r.receipt_json IS NULL`, run).Scan(&reason)
			if err != nil || reason != code {
				t.Fatalf("got %q, expected %q: %v", reason, code, err)
			}
		})
	}
}
