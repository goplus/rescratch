package collection

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/storage"
	"github.com/goplus/rescratch/model"
)

func TestPostgresRoundLifecycle(t *testing.T) {
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	testURL, err := url.Parse(dsn)
	if err != nil {
		t.Fatal("invalid test database URL")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	defer admin.Close()
	name := "collection_" + uuid.NewString()[:8]
	if _, err := admin.Exec("CREATE DATABASE " + name); err != nil {
		t.Fatal(err)
	}
	defer func() {
		if _, err := admin.Exec("DROP DATABASE " + name); err != nil {
			t.Error(err)
		}
	}()
	testURL.Path = "/" + name
	db, err := sql.Open("postgres", testURL.String())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	for _, name := range []string{"001_mirror.sql", "003_sync.sql", "004_storage_objects.sql", "005_collection_runs_cursor.sql", "006_thumbnail_verification.sql", "007_observation_metadata.sql"} {
		migration, err := os.ReadFile(filepath.Join("../../migrations", name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err = db.ExecContext(ctx, string(migration)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}
	p := Postgres{DB: db}
	var manifest strings.Builder
	for id := 1000; id > 0; id-- {
		fmt.Fprintf(&manifest, "%d\r\n", id)
	}
	raw := []byte(manifest.String())
	digest := objectOf(raw).SHA256
	if _, err = p.Start(ctx, "fixture.txt", raw, "wrong-digest", 1, 2); err == nil {
		t.Fatal("accepted wrong manifest digest")
	}
	short := []byte("1\r\n")
	if _, err := p.Start(ctx, "short.txt", short, objectOf(short).SHA256, 1, 2); err == nil {
		t.Fatal("accepted a short manifest with the correct digest")
	}
	run, err := p.Start(ctx, "fixture.txt", raw, digest, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.RecordThrottle(ctx, run, model.ControlEvent{At: time.Now(), Action: model.ControlActionThrottle,
		Reason: "UPSTREAM_HTTP_429", PreviousRPS: 1, NewRPS: 0.5}); err != nil {
		t.Fatal(err)
	}
	var throttles, events int
	err = db.QueryRowContext(ctx, "SELECT throttle_count,jsonb_array_length(control_events) FROM mirror.collection_runs WHERE run_id=$1", run).Scan(&throttles, &events)
	if err != nil || throttles != 1 || events != 1 {
		t.Fatalf("throttle audit = %d, events = %d, error = %v", throttles, events, err)
	}
	var storedDigest string
	var count int
	err = db.QueryRowContext(ctx, "SELECT config_sha256, configured_project_count FROM mirror.collection_runs WHERE run_id=$1", run).Scan(&storedDigest, &count)
	if err != nil || storedDigest != digest || count != 1000 {
		t.Fatalf("run row: %s %d %v", storedDigest, count, err)
	}
	tasks, err := p.Claim(ctx, run, 1)
	if err != nil || len(tasks) != 1 || tasks[0].ProjectID != 1 || tasks[0].hasPlan {
		t.Fatalf("first claim: %v %v", tasks, err)
	}
	statuses, err := p.Statuses(ctx, run, []int64{1, 2, 1001})
	if err != nil || len(statuses) != 2 || statuses[1] != model.CollectionResultCollecting || statuses[2] != model.CollectionResultPending {
		t.Fatalf("batch statuses: %v %v", statuses, err)
	}
	tasks, err = p.Claim(ctx, run, 1)
	if err != nil || len(tasks) != 1 || tasks[0].ProjectID != 2 {
		t.Fatalf("second claim: %v %v", tasks, err)
	}
	if done, err := p.Finish(ctx, run); done || err != nil {
		t.Fatalf("unfinished round: %t %v", done, err)
	}
	httpStatus := int16(200)
	err = p.Audit(ctx, model.RequestAttempt{RunID: run, ProjectID: 1, EndpointKind: model.EndpointMetadata,
		TargetIdentifier: "project:1", RequestedAt: time.Now(), HTTPStatus: &httpStatus, Succeeded: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "UPDATE mirror.collection_run_results SET status='complete',finished_at=NOW() WHERE run_id=$1", run)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := p.Finish(ctx, run); !done || err != nil {
		t.Fatalf("finished round: %t %v", done, err)
	}
	for _, scenario := range []string{"success", "publication failure", "truncated Storage response", "upstream pause", "invalid configuration", "negative capacity"} {
		t.Run(scenario, func(t *testing.T) { testRunRound(t, p, raw, digest, scenario) })
	}
	t.Run("real Storage", func(t *testing.T) { testCollectorWithStorage(t, db) })
	t.Run("snapshot publication recovery", func(t *testing.T) { testSnapshotPublication(t, p, raw, digest) })
	t.Run("pending source publication", func(t *testing.T) { testPendingPublication(t, p) })
	t.Run("version publication", func(t *testing.T) { testVersionPublication(t, p) })
	t.Run("older version asset coverage", func(t *testing.T) { testOlderVersionAssets(t, p) })
	t.Run("snapshot object repair", func(t *testing.T) { testSnapshotObjectRepair(t, p) })
	t.Run("unchanged publication", func(t *testing.T) { testUnchangedPublication(t, p) })
}

func testCollectorWithStorage(t *testing.T, db *sql.DB) {
	t.Helper()
	objects, err := storage.OpenLocalObjects(storage.NewSnapshots(db), t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	const token = "local-integration-token"
	handler, err := storage.NewHandler(objects, token, []string{"scratch-1", "scratch-2"})
	if err != nil {
		t.Fatal(err)
	}
	archiveServer := httptest.NewTLSServer(handler)
	defer archiveServer.Close()
	archive := HTTPArchive{Client: archiveServer.Client(), BaseURL: archiveServer.URL, Token: token, MaxObjectBytes: 1 << 20}

	fixture := func(path string) []byte {
		t.Helper()
		data, err := os.ReadFile(filepath.Join("../../testdata/m1/scratch", path))
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	source := fixture("project-a.json")
	_, names, err := sourceLayout(source)
	if err != nil || len(names) != 1 {
		t.Fatalf("source fixture assets = %v, err = %v", names, err)
	}
	asset := fixture(filepath.Join("assets", names[0]))
	assetRequests := 0
	gate := &testGate{}
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metadata/1", "/metadata/2":
			fmt.Fprintf(w, `{"id":%s,"public":true,"history":{"modified":"2026-01-01T00:00:00Z"}}`, filepath.Base(r.URL.Path))
		case "/project/1", "/project/2":
			_, _ = w.Write(source)
		case "/asset/" + names[0] + "/get/":
			_, _ = w.Write(asset)
		default:
			t.Errorf("unexpected Scratch request %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	}))
	defer upstream.Close()
	modified := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	var result Result
	collector := Collector{
		Scratch: Scratch{
			Client: upstream.Client(), Gate: gate, Attempts: 1, MaxBytes: 1 << 20, ProjectHost: "127.0.0.1",
			MetadataURL: upstream.URL + "/metadata", ProjectURL: upstream.URL + "/project", AssetURL: upstream.URL + "/asset",
			Audit: func(_ context.Context, attempt model.RequestAttempt) error {
				if attempt.EndpointKind == model.EndpointAsset {
					assetRequests++
				}
				return nil
			},
		},
		Archive: archive,
		State: func(context.Context, int64) (ProjectState, error) {
			return ProjectState{Thumbnail: objectOf([]byte("stored thumbnail")), ThumbnailModified: &modified}, nil
		},
		Publish: func(_ context.Context, _ uuid.UUID, _ int64, r Result) error {
			result = r
			return nil
		},
		MetadataTTL: time.Minute,
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	for _, id := range []int64{1, 2} {
		if err := collector.Process(ctx, uuid.New(), ProjectTask{ProjectID: id}); err != nil {
			t.Fatalf("collect project %d: %v", id, err)
		}
		if result.Status != model.CollectionResultComplete || !result.FilesComplete || result.RepoID != fmt.Sprintf("scratch-%d", id) ||
			len(result.Files) != 2 || result.Source.Object != objectOf(source) || result.Files[1] != (File{Path: names[0], Object: objectOf(asset)}) {
			t.Fatalf("project %d archive result: %+v", id, result)
		}
		for index, want := range [][]byte{source, asset} {
			got, found, err := archive.Read(ctx, result.RepoID, result.Files[index].SHA256)
			if err != nil || !found || !bytes.Equal(got, want) {
				t.Fatalf("read %s from %s: found = %v, bytes = %d, err = %v", result.Files[index].Path, result.RepoID, found, len(got), err)
			}
		}
		if assetRequests != 1 {
			t.Fatalf("after project %d: Scratch asset requests = %d, want 1", id, assetRequests)
		}
	}
}

type interruptedCheckArchive struct {
	Archive
	http HTTPArchive
}

func (a interruptedCheckArchive) Check(ctx context.Context, repo, algorithm, digest string) (Object, bool, error) {
	if repo == "scratch-1" {
		return a.http.Check(ctx, repo, algorithm, digest)
	}
	return a.Archive.Check(ctx, repo, algorithm, digest)
}

func testRunRound(t *testing.T, p Postgres, raw []byte, digest string, scenario string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	run, err := p.Start(ctx, "fixture.txt", raw, digest, 1000, 1)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := p.DB.ExecContext(cleanup, `
			UPDATE mirror.collection_runs SET status='failed',finished_at=NOW()
			WHERE run_id=$1 AND status='running'`, run); err != nil {
			t.Errorf("close test round: %v", err)
		}
	})
	_, err = p.DB.ExecContext(ctx, `
		UPDATE mirror.collection_run_results SET status='complete',finished_at=NOW()
		WHERE run_id=$1 AND project_id>2`, run)
	if err != nil {
		t.Fatal(err)
	}
	source := []byte(`{"targets":[]}`)
	upstream := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metadata/1":
			if scenario == "truncated Storage response" {
				fmt.Fprint(w, `{"id":1,"public":true}`)
				return
			}
			if scenario == "upstream pause" {
				w.Header().Set("Retry-After", "3600")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case "/metadata/2":
			fmt.Fprint(w, `{"id":2,"public":true,"history":{"modified":"2026-01-01T00:00:00Z"}}`)
		case "/project/1", "/project/2":
			w.Write(source)
		default:
			t.Errorf("unexpected Scratch path %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer upstream.Close()
	gate, err := NewRateGate(1000)
	if err != nil {
		t.Fatal(err)
	}
	modified := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	publishErr := errors.New("publish unavailable")
	collector := Collector{
		Scratch: Scratch{Client: upstream.Client(), Gate: gate, Audit: p.Audit,
			Attempts: 1, MaxBytes: 1024, MetadataURL: upstream.URL + "/metadata", ProjectURL: upstream.URL + "/project",
			ProjectHost: "127.0.0.1"},
		Archive: &archiveFixture{sha: make(map[string][]byte), md5: make(map[string]Object)},
		State: func(context.Context, int64) (ProjectState, error) {
			return ProjectState{Thumbnail: objectOf([]byte("stored thumbnail")), ThumbnailModified: &modified}, nil
		},
		MetadataTTL:  time.Minute,
		PutThumbnail: func(context.Context, Object, []byte) error { return errors.New("unexpected thumbnail upload") },
		Publish: func(ctx context.Context, run uuid.UUID, id int64, result Result) error {
			if id == 2 && (result.Status != model.CollectionResultComplete || !result.FilesComplete ||
				len(result.Files) != 1 || result.Files[0].Object != objectOf(source)) {
				return fmt.Errorf("unexpected Worker result: %+v", result)
			}
			if id == 1 && scenario == "truncated Storage response" &&
				(result.Status != model.CollectionResultFailed || result.ErrorCode != "ARCHIVE_UNAVAILABLE" || result.KeepPendingSource) {
				return fmt.Errorf("unexpected Storage failure result: %+v", result)
			}
			if id == 2 && scenario == "publication failure" {
				return publishErr
			}
			update, err := p.DB.ExecContext(ctx, `
				UPDATE mirror.collection_run_results SET status=$3,finished_at=NOW()
				WHERE run_id=$1 AND project_id=$2 AND status='collecting'`, run, id, result.Status)
			if err != nil {
				return err
			}
			count, err := update.RowsAffected()
			if err != nil || count != 1 {
				return fmt.Errorf("settlement updated %d rows: %v", count, err)
			}
			return nil
		},
	}
	if scenario == "truncated Storage response" {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/internal/v1/repos/scratch-1/objects/check" {
				t.Errorf("unexpected Storage request %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Length", "100")
			fmt.Fprint(w, "{")
		}))
		defer server.Close()
		collector.Archive = interruptedCheckArchive{
			Archive: collector.Archive,
			http:    HTTPArchive{Client: server.Client(), BaseURL: server.URL, Token: "test-token"},
		}
	}
	if scenario == "invalid configuration" {
		collector.MetadataTTL = 0
	}
	capacity := 1
	if scenario == "negative capacity" {
		capacity = -1
	}
	err = collector.RunRound(ctx, p, run, capacity, 1)
	wantRun, wantTask := model.CollectionRunStatusSucceeded, model.CollectionResultComplete
	wantFirst, wantAttempts := model.CollectionResultInaccessible, 3
	var pause *RetryAfterError
	switch scenario {
	case "publication failure":
		wantRun, wantTask = model.CollectionRunStatusRunning, model.CollectionResultCollecting
		if !errors.Is(err, publishErr) {
			t.Fatalf("RunRound error = %v, want %v", err, publishErr)
		}
	case "upstream pause":
		wantRun, wantFirst, wantTask = model.CollectionRunStatusRunning, model.CollectionResultCollecting, model.CollectionResultPending
		wantAttempts = 1
		if !errors.As(err, &pause) {
			t.Fatalf("RunRound pause = %v", err)
		}
	case "invalid configuration", "negative capacity":
		wantRun, wantFirst, wantTask = model.CollectionRunStatusRunning, model.CollectionResultPending, model.CollectionResultPending
		wantAttempts = 0
		if err == nil {
			t.Fatal("RunRound accepted invalid configuration")
		}
	default:
		if err != nil {
			t.Fatal(err)
		}
		if scenario == "truncated Storage response" {
			wantFirst = model.CollectionResultFailed
			wantAttempts = 4
		}
	}
	statuses, err := p.Statuses(ctx, run, []int64{1, 2, 3})
	if err != nil || statuses[1] != wantFirst || statuses[2] != wantTask || statuses[3] != model.CollectionResultComplete {
		t.Fatalf("project statuses = %v, error = %v", statuses, err)
	}
	var runStatus model.CollectionRunStatus
	var attempts, pauses int
	var resumeAt sql.NullTime
	err = p.DB.QueryRowContext(ctx, `
		SELECT status,(SELECT count(*) FROM mirror.request_attempts WHERE run_id=$1),pause_count,
		       (SELECT (event->>'resume_at')::timestamptz FROM jsonb_array_elements(control_events) AS event
		        WHERE event->>'action'='pause')
		FROM mirror.collection_runs WHERE run_id=$1`, run).Scan(&runStatus, &attempts, &pauses, &resumeAt)
	if err != nil || runStatus != wantRun || attempts != wantAttempts {
		t.Fatalf("round status = %s, request attempts = %d, error = %v", runStatus, attempts, err)
	}
	if pause == nil {
		if pauses != 0 || resumeAt.Valid {
			t.Fatalf("unexpected pause: %d, %v", pauses, resumeAt)
		}
	} else if pauses != 1 || !resumeAt.Valid || pause.ResumeAt.Sub(resumeAt.Time).Abs() > time.Microsecond {
		t.Fatalf("persisted pause = %d, %v, want %s", pauses, resumeAt, pause.ResumeAt)
	}
}
