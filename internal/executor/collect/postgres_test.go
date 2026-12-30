package collect

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestPostgresRoundLifecycle(t *testing.T) {
	ctx := t.Context()
	db := testpostgres.New(t, "../../../migrations")
	p := Postgres{DB: db}
	run := seedCollectionRound(t, ctx, db, 1, 2)
	if err := p.RecordThrottle(ctx, run, scratch.ControlEvent{At: time.Now(), Action: archiveapi.ControlActionThrottle,
		Reason: "UPSTREAM_HTTP_429", PreviousRPS: 1, NewRPS: 0.5}); err != nil {
		t.Fatal(err)
	}
	var throttles, events int
	if err := db.QueryRowContext(ctx, "SELECT throttle_count,jsonb_array_length(control_events) FROM sync.collection_runs WHERE run_id=$1", run).Scan(&throttles, &events); err != nil || throttles != 1 || events != 1 {
		t.Fatalf("throttle audit = %d, events = %d, error = %v", throttles, events, err)
	}
	tasks, err := p.Claim(ctx, run, 1)
	if err != nil || len(tasks) != 1 || tasks[0].ProjectID != 1 {
		t.Fatalf("first claim: %v %v", tasks, err)
	}
	statuses, err := p.Statuses(ctx, run, []int64{1, 2, 1001})
	if err != nil || len(statuses) != 2 || statuses[1] != archiveapi.CollectionResultCollecting || statuses[2] != archiveapi.CollectionResultPending {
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
	t.Run("shared request audit", func(t *testing.T) {
		writer := Postgres{DB: db, audits: &auditQueue{db: db}}
		var m meter
		ctx := context.WithValue(ctx, meterKey{}, &m)
		size := int64(17)
		done := make(chan error, 80)
		for range 80 {
			go func() {
				done <- writer.Audit(ctx, scratch.RequestAttempt{RunID: run, ProjectID: 2, EndpointKind: archiveapi.EndpointMetadata,
					TargetIdentifier: "project:2", RequestedAt: time.Now(), HTTPStatus: &httpStatus, ResponseBytes: &size, Succeeded: true})
			}()
		}
		for range 80 {
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		}
		var n int
		if err := db.QueryRowContext(ctx, "SELECT count(*) FROM sync.request_attempts WHERE run_id=$1 AND project_id=2", run).Scan(&n); err != nil || n != 80 || m.requests.Load() != 80 || m.download.Load() != 80*size {
			t.Fatal(n, err)
		}
	})
	err = p.Audit(ctx, scratch.RequestAttempt{RunID: run, ProjectID: 1, EndpointKind: archiveapi.EndpointMetadata,
		TargetIdentifier: "project:1", RequestedAt: time.Now(), HTTPStatus: &httpStatus, Succeeded: true})
	if err != nil {
		t.Fatal(err)
	}
	_, err = db.ExecContext(ctx, "UPDATE sync.collection_run_results SET status='complete',finished_at=NOW() WHERE run_id=$1", run)
	if err != nil {
		t.Fatal(err)
	}
	if done, err := p.Finish(ctx, run); !done || err != nil {
		t.Fatalf("finished round: %t %v", done, err)
	}
	for _, scenario := range []string{"success", "publication failure", "truncated Storage response", "upstream pause", "invalid configuration", "negative capacity"} {
		t.Run(scenario, func(t *testing.T) { testRunRound(t, p, scenario) })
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

func seedCollectionRound(t *testing.T, ctx context.Context, db *sql.DB, rps float64, workers int) uuid.UUID {
	t.Helper()
	run := uuid.New()
	_, err := db.ExecContext(ctx, `WITH seeded AS (
 INSERT INTO sync.collection_runs(run_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count)
 VALUES($1,'fixture.txt',1000,'running',now(),$2,$3) RETURNING run_id
 )
 INSERT INTO sync.collection_run_results(run_id,project_id,status)
 SELECT seeded.run_id,id,'pending' FROM seeded CROSS JOIN generate_series(1,1000) AS project(id)`, run, rps, workers)
	if err != nil {
		t.Fatal(err)
	}
	return run
}

func testRunRound(t *testing.T, p Postgres, scenario string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	run := seedCollectionRound(t, ctx, p.DB, 1000, 1)
	t.Cleanup(func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if _, err := p.DB.ExecContext(cleanup, `
			UPDATE sync.collection_runs SET status='failed',finished_at=NOW()
			WHERE run_id=$1 AND status='running'`, run); err != nil {
			t.Errorf("close test round: %v", err)
		}
	})
	_, err := p.DB.ExecContext(ctx, `
		UPDATE sync.collection_run_results SET status='complete',finished_at=NOW()
		WHERE run_id=$1 AND project_id>2`, run)
	if err != nil {
		t.Fatal(err)
	}
	source := []byte(`{"targets":[]}`)
	secondChecking := make(chan struct{})
	firstPublished := make(chan struct{})
	fixtureServer := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/metadata/1":
			if scenario == "truncated Storage response" {
				fmt.Fprint(w, `{"id":1,"public":true}`)
				return
			}
			if scenario == "upstream pause" {
				// 两个检查都已发出，再让其中一个触发暂停。
				select {
				case <-secondChecking:
				case <-r.Context().Done():
					return
				}
				w.Header().Set("Retry-After", "3600")
				w.WriteHeader(http.StatusTooManyRequests)
				return
			}
			w.WriteHeader(http.StatusNotFound)
		case "/metadata/2":
			if scenario == "upstream pause" {
				// 另一个作品的元数据在途，直到本轮因 429 中止才断开。
				close(secondChecking)
				<-r.Context().Done()
				return
			}
			fmt.Fprint(w, `{"id":2,"public":true,"history":{"modified":"2026-01-01T00:00:00Z"}}`)
		case "/project/1", "/project/2":
			w.Write(source)
		default:
			t.Errorf("unexpected Scratch path %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer fixtureServer.Close()
	gate, err := NewRateGate(1000)
	if err != nil {
		t.Fatal(err)
	}
	modified := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	publishErr := errors.New("publish unavailable")
	collector := Collector{
		Scratch: scratch.New(scratch.Config{
			Client:   fixtureServer.Client(),
			Gate:     gate,
			Attempts: 1,
			MaxBytes: 1024,
			Endpoints: scratch.Endpoints{Metadata: fixtureServer.URL + "/metadata", Project: fixtureServer.URL + "/project",
				ProjectHost: "127.0.0.1"},
		}, p.Audit),
		Archive: &archiveFixture{sha: make(map[string][]byte), md5: make(map[string]Object)},
		Planner: stateFunc(func(_ context.Context, id int64) (ProjectState, error) {
			return ProjectState{RepoID: fmt.Sprintf("scratch-%d", id), Thumbnail: objectOf([]byte("stored thumbnail")), ThumbnailModified: &modified}, nil
		}),
		MetadataTTL: time.Minute,
		PhaseSetter: setPhaseFunc(func(ctx context.Context, run uuid.UUID, id int64, phase string) error {
			_, err := p.DB.ExecContext(ctx, `UPDATE sync.collection_run_results
 SET phase=$3,phase_updated_at=now() WHERE run_id=$1 AND project_id=$2 AND status='collecting'`, run, id, phase)
			return err
		}),
		Publisher: publishFunc(func(ctx context.Context, run uuid.UUID, id int64, result Result) error {
			if id == 2 && (result.Status != archiveapi.CollectionResultComplete || !result.FilesComplete ||
				len(result.Files) != 1 || result.Files[0].Object != objectOf(source)) {
				return fmt.Errorf("unexpected Worker result: %+v", result)
			}
			if id == 1 && scenario == "truncated Storage response" {
				return errors.New("storage failure unexpectedly published")
			}
			if id == 2 && scenario == "publication failure" {
				select {
				case <-firstPublished:
					return publishErr
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			update, err := p.DB.ExecContext(ctx, `
				UPDATE sync.collection_run_results SET status=$3,finished_at=NOW()
				WHERE run_id=$1 AND project_id=$2 AND status='collecting'`, run, id, result.Status)
			if err != nil {
				return err
			}
			count, err := update.RowsAffected()
			if err != nil || count != 1 {
				return fmt.Errorf("settlement updated %d rows: %v", count, err)
			}
			if id == 1 && scenario == "publication failure" {
				close(firstPublished)
			}
			return nil
		}),
	}
	var previousClaims atomic.Int32
	if scenario == "truncated Storage response" {
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodPost || r.URL.Path != "/internal/v1/repos/scratch-1/objects/check" {
				t.Errorf("unexpected Storage request %s %s", r.Method, r.URL.Path)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			switch previousClaims.Load() {
			case 0:
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			case 1:
				fmt.Fprint(w, "invalid JSON")
				return
			}
			w.Header().Set("Content-Length", "100")
			fmt.Fprint(w, "{")
		}))
		defer server.Close()
		p.RetryBackoff = time.Hour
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
	if scenario == "truncated Storage response" {
		for claim := 1; claim < maxTaskAttempts; claim++ {
			if err == nil {
				t.Fatal("finished before the retry budget was exhausted")
			}
			var waiting, otherComplete bool
			if err := p.DB.QueryRowContext(ctx, `SELECT
 status='pending' AND phase IS NULL AND attempt_count=$2 AND retry_after>now(),
 (SELECT status='complete' FROM sync.collection_run_results WHERE run_id=$1 AND project_id=2)
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=1`, run, claim).Scan(&waiting, &otherComplete); err != nil {
				t.Fatal(err)
			}
			if !waiting || !otherComplete {
				t.Fatalf("after claim %d: waiting=%v other complete=%v", claim, waiting, otherComplete)
			}
			expireTaskRetry(t, p.DB, run)
			previousClaims.Add(1)
			err = collector.RunRound(ctx, p, run, capacity, 1)
		}
		var code, reason string
		if readErr := p.DB.QueryRowContext(ctx, "SELECT error_code,last_failure_reason FROM sync.collection_run_results WHERE run_id=$1 AND project_id=1", run).Scan(&code, &reason); readErr != nil || code != "ARCHIVE_UNAVAILABLE" || reason != "INCOMPLETE_RESPONSE" {
			t.Fatalf("exhausted storage retries: code=%s reason=%s err=%v", code, reason, readErr)
		}
	}
	wantRun, wantTask := archiveapi.CollectionRunStatusSucceeded, archiveapi.CollectionResultComplete
	wantFirst, wantAttempts := archiveapi.CollectionResultInaccessible, 3
	var pause *scratch.RetryAfterError
	switch scenario {
	case "publication failure":
		wantRun, wantTask = archiveapi.CollectionRunStatusRunning, archiveapi.CollectionResultCollecting
		if !errors.Is(err, publishErr) {
			t.Fatalf("RunRound error = %v, want %v", err, publishErr)
		}
	case "upstream pause":
		// 两个作品同时检查：一个收到 429 后本轮中止，两个都退回可重领状态。
		wantRun, wantFirst, wantTask = archiveapi.CollectionRunStatusRunning, archiveapi.CollectionResultPending, archiveapi.CollectionResultPending
		wantAttempts = 2
		if !errors.As(err, &pause) {
			t.Fatalf("RunRound pause = %v", err)
		}
	case "invalid configuration", "negative capacity":
		wantRun, wantFirst, wantTask = archiveapi.CollectionRunStatusRunning, archiveapi.CollectionResultPending, archiveapi.CollectionResultPending
		wantAttempts = 0
		if err == nil {
			t.Fatal("RunRound accepted invalid configuration")
		}
	default:
		if err != nil {
			t.Fatal(err)
		}
		if scenario == "truncated Storage response" {
			wantFirst = archiveapi.CollectionResultFailed
			wantAttempts = 8
		}
	}
	statuses, err := p.Statuses(ctx, run, []int64{1, 2, 3})
	if err != nil || statuses[1] != wantFirst || statuses[2] != wantTask || statuses[3] != archiveapi.CollectionResultComplete {
		t.Fatalf("project statuses = %v, error = %v", statuses, err)
	}
	var runStatus archiveapi.CollectionRunStatus
	var attempts, pauses int
	var resumeAt sql.NullTime
	err = p.DB.QueryRowContext(ctx, `
		SELECT status,(SELECT count(*) FROM sync.request_attempts WHERE run_id=$1),pause_count,
		       (SELECT (event->>'resume_at')::timestamptz FROM jsonb_array_elements(control_events) AS event
		        WHERE event->>'action'='pause')
		FROM sync.collection_runs WHERE run_id=$1`, run).Scan(&runStatus, &attempts, &pauses, &resumeAt)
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
