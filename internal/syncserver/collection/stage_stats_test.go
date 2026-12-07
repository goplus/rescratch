package collection

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/goplus/rescratch/model"
)

type stageTransport func(*http.Request) (*http.Response, error)

func (f stageTransport) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

type delayedGate struct{ testGate }

func (*delayedGate) Wait(context.Context) error { time.Sleep(100 * time.Millisecond); return nil }

type delayedUpload struct{ Archive }

func (a delayedUpload) Put(ctx context.Context, repo string, obj Object, md5 string, data []byte) error {
	time.Sleep(200 * time.Millisecond)
	return a.Archive.Put(ctx, repo, obj, md5, data)
}

func testSample(t *testing.T, s *stageStats, key string, samples, total, max int64) {
	t.Helper()
	if got := s.delta[key]; got != (stageSample{samples, total, max}) {
		t.Fatalf("%s = %+v, want %d/%d/%d", key, got, samples, total, max)
	}
}

func TestParallelAssetStageTimes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		up := newParallelUpstream(t, 2, 0)
		stats := new(stageStats)
		ctx := context.WithValue(t.Context(), statsKey{}, stats)
		transport := stageTransport(func(r *http.Request) (*http.Response, error) {
			time.Sleep(time.Second)
			name := strings.Split(r.URL.Path, "/")[1]
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(up.data[name])))}, nil
		})
		c := Collector{Scratch: Scratch{Client: &http.Client{Transport: transport}, Gate: &testGate{}, AssetURL: "https://scratch.invalid", Attempts: 1, MaxBytes: 1024, Audit: func(context.Context, model.RequestAttempt) error { return nil }},
			Archive: measuredArchive{delayedUpload{&archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}}}, assetJobs: make(chan assetJob, 2)}
		var workers sync.WaitGroup
		for range 2 {
			workers.Go(func() { c.assetWorker(c.assetJobs) })
		}
		start := time.Now()
		out, err := c.sharedAssets(ctx, requestKey{}, "repo", up.names)
		close(c.assetJobs)
		workers.Wait()
		if err != nil || len(out) != 2 || out[0].err != nil || out[1].err != nil {
			t.Fatalf("assets = %+v, %v", out, err)
		}
		if elapsed := time.Since(start); elapsed != 1200*time.Millisecond {
			t.Fatalf("elapsed=%s", elapsed)
		}
		testSample(t, stats, "assets", 2, 2000, 1000)
		testSample(t, stats, "uploading", 2, 400, 200)
		testSample(t, stats, "waitQueue", 2, 0, 0)
	})
}

func TestRequestRetryStageTimes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		up := newParallelUpstream(t, 1, 0)
		stats := new(stageStats)
		ctx := context.WithValue(t.Context(), statsKey{}, stats)
		attempts, audits := 0, 0
		transport := stageTransport(func(*http.Request) (*http.Response, error) {
			attempts++
			if attempts == 1 {
				time.Sleep(300 * time.Millisecond)
				return &http.Response{StatusCode: 503, Body: http.NoBody}, nil
			}
			time.Sleep(200 * time.Millisecond)
			return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader(string(up.data[up.names[0]])))}, nil
		})
		c := Collector{Scratch: Scratch{Client: &http.Client{Transport: transport}, Gate: &delayedGate{}, AssetURL: "https://scratch.invalid", Attempts: 2, MaxBytes: 1024, Backoff: 500 * time.Millisecond, Audit: func(context.Context, model.RequestAttempt) error { audits++; return nil }},
			Archive: measuredArchive{&archiveFixture{sha: map[string][]byte{}, md5: map[string]Object{}}}}
		if _, _, err := c.asset(ctx, requestKey{}, "repo", up.names[0], nil); err != nil || audits != 2 {
			t.Fatalf("audit=%d err=%v", audits, err)
		}
		testSample(t, stats, "assets", 1, 500, 500)
		testSample(t, stats, "waitGate", 2, 200, 100)
		testSample(t, stats, "waitRetry", 1, 500, 500)
	})
}

func readStages(t *testing.T, db *sql.DB, run uuid.UUID, id int64) *stageStats {
	t.Helper()
	var raw []byte
	if err := db.QueryRow("SELECT coalesce(stage_stats,'{}'::jsonb) FROM sync.collection_run_results WHERE run_id=$1 AND project_id=$2", run, id).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	s := new(stageStats)
	if err := json.Unmarshal(raw, &s.delta); err != nil {
		t.Fatal(err)
	}
	return s
}

func TestBudgetStagesSurviveSettlement(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := seedPipelineRound(t, db, 1)
	stats := new(stageStats)
	synctest.Test(t, func(t *testing.T) {
		ctx := context.WithValue(t.Context(), statsKey{}, stats)
		modified := time.Now()
		c := Collector{MetadataTTL: time.Minute, Archive: &archiveFixture{}, State: func(context.Context, int64) (ProjectState, error) {
			time.Sleep(400 * time.Millisecond)
			return ProjectState{RepoID: "repo"}, nil
		},
			Scratch: Scratch{Client: &http.Client{Transport: stageTransport(func(r *http.Request) (*http.Response, error) {
				<-r.Context().Done()
				// 请求退出前可能仍需清理连接，这段时间在预算之外。
				time.Sleep(150 * time.Millisecond)
				return nil, r.Context().Err()
			})}, Gate: &testGate{}, Attempts: 1, MaxBytes: 1024, ProjectURL: "https://scratch.invalid/project", ProjectHost: "scratch.invalid", Audit: func(context.Context, model.RequestAttempt) error { return nil }}}
		task := ProjectTask{ProjectID: 1, deadline: time.Now().Add(time.Second), Metadata: &CheckedScratchMetadata{projectID: 1, observedAt: modified, modified: &modified}}
		if err := c.Process(ctx, run, task); !errors.Is(err, errProjectBudgetExceeded) {
			t.Fatalf("budget error: %v", err)
		}
	})
	pg := Postgres{DB: db}
	if err := pg.settleBudget(context.WithValue(t.Context(), statsKey{}, stats), run, 1); err != nil {
		t.Fatal(err)
	}
	var code string
	if err := db.QueryRow("SELECT error_code FROM sync.collection_run_results WHERE run_id=$1 AND project_id=1", run).Scan(&code); err != nil || code != "COLLECTION_BUDGET_EXCEEDED" {
		t.Fatalf("budget settlement: code=%s error=%v", code, err)
	}
	persisted := readStages(t, db, run, 1)
	testSample(t, persisted, "checking", 1, 400, 400)
	testSample(t, persisted, "downloading", 1, 600, 600)
}

func TestClaimAccountsForRetryOnce(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := seedPipelineRound(t, db, 3)
	if _, err := db.Exec(`UPDATE sync.collection_run_results SET retry_after=now()-interval '3 seconds',
 retry_since=CASE WHEN project_id=1 THEN now()-interval '8 seconds' END WHERE run_id=$1`, run); err != nil {
		t.Fatal(err)
	}
	pg := Postgres{DB: db}
	if tasks, err := pg.Claim(t.Context(), run, 3); err != nil || len(tasks) != 3 {
		t.Fatalf("claimed %v: %v", tasks, err)
	}
	if _, err := db.Exec("UPDATE sync.collection_run_results SET status='pending' WHERE run_id=$1", run); err != nil {
		t.Fatal(err)
	}
	if _, err := pg.Claim(t.Context(), run, 3); err != nil {
		t.Fatal(err)
	}
	testSample(t, readStages(t, db, run, 1), "waitRetry", 1, 5000, 5000)
	if got := readStages(t, db, run, 2); len(got.delta) != 0 {
		t.Fatalf("legacy/pause wait counted: %v", got.delta)
	}
}

func TestSettleTimingExcludesPendingSourceWrite(t *testing.T) {
	db, run, _, _, _ := workerWithPorts(t)
	if _, err := db.Exec(`CREATE FUNCTION delay_pending_source() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN NEW.observed_at := clock_timestamp(); PERFORM pg_sleep(0.5); RETURN NEW; END $$;
 CREATE TRIGGER delay_pending_source BEFORE INSERT ON sync.pending_source_retries
 FOR EACH ROW EXECUTE FUNCTION delay_pending_source()`); err != nil {
		t.Fatal(err)
	}
	ctx := context.WithValue(t.Context(), statsKey{}, new(stageStats))
	pg := Postgres{DB: db}
	start := time.Now()
	pending := &model.PendingSourceRetry{
		ProjectID: workerProject, RepoID: "repo", ObservedAt: start, SourceSHA256: objectOf([]byte("source")).SHA256,
	}
	if err := pg.settleUpdate(ctx, run, workerProject, start, pending, `UPDATE sync.collection_run_results
 SET retry_since=now() WHERE run_id=$1 AND project_id=$2`, run, workerProject); err != nil {
		t.Fatal(err)
	}
	var writeStarted time.Time
	if err := db.QueryRow(`SELECT observed_at FROM sync.pending_source_retries WHERE project_id=$1`, workerProject).Scan(&writeStarted); err != nil {
		t.Fatal(err)
	}
	sample := readStages(t, db, run, workerProject).delta["settle"]
	if sample.Samples != 1 || sample.TotalMs > (writeStarted.Sub(start)+10*time.Millisecond).Milliseconds() {
		t.Fatalf("settle sample = %+v, pending source write started after %v", sample, writeStarted.Sub(start))
	}
}

// Reject the final COMMIT after the business update and the statistics update both succeeded.
func TestStageCheckpointRollback(t *testing.T) {
	db, run, scratch, archive, remote := workerWithPorts(t)
	pg := Postgres{DB: db, RetryBackoff: time.Second}
	if _, err := pg.Claim(t.Context(), run, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE FUNCTION reject_stage_commit() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'injected stage commit failure'; END $$;
 CREATE CONSTRAINT TRIGGER reject_stage_commit AFTER UPDATE OF stage_stats ON sync.collection_run_results
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_stage_commit()`); err != nil {
		t.Fatal(err)
	}
	result := Result{RepoID: "repo", Status: model.CollectionResultInaccessible, ObservedAt: time.Now()}
	w := newTestWorker(db, scratch, archive, remote)
	stats := new(stageStats)
	stats.add("checking", 100*time.Millisecond)
	ctx := context.WithValue(t.Context(), statsKey{}, stats)
	assertRollback := func(err error) {
		t.Helper()
		if err == nil || !strings.Contains(err.Error(), "injected stage commit failure") {
			t.Fatalf("unexpected error: %v", err)
		}
		var clean bool
		if err := db.QueryRow(`SELECT r.stage_stats IS NULL AND r.retry_since IS NULL AND r.status='collecting' AND r.phase='checking'
   AND NOT EXISTS (SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=r.run_id AND p.project_id=r.project_id)
   AND NOT EXISTS (SELECT 1 FROM sync.pending_source_retries p WHERE p.project_id=r.project_id)
   FROM sync.collection_run_results r WHERE run_id=$1 AND project_id=$2`, run, workerProject).Scan(&clean); err != nil || !clean {
			t.Fatalf("rollback: clean=%v err=%v", clean, err)
		}
	}
	assertRollback(w.publish(ctx, run, workerProject, result))
	assertRollback(pg.settleTaskFailure(ctx, run, workerProject, &upstreamFailure{
		Code: "UPSTREAM_HTTP_503",
		pendingSource: &model.PendingSourceRetry{
			ProjectID: workerProject, RepoID: "repo", SourceSHA256: objectOf([]byte("source")).SHA256,
			ObservedAt: result.ObservedAt,
		},
	}))
	assertRollback(pg.failTask(ctx, run, workerProject, "TASK_REJECTED"))
	if _, err := db.Exec("DROP TRIGGER reject_stage_commit ON sync.collection_run_results"); err != nil {
		t.Fatal(err)
	}
	// After restart, only the new attempt's observations are available.
	remote.publish = func(id int64, key string, _ json.RawMessage) (catalog.Receipt, error) {
		return catalog.Receipt{ProjectID: id, RepoID: "repo", PublicationID: key, Status: model.CollectionResultInaccessible, PublishedAt: result.ObservedAt}, nil
	}
	fresh := new(stageStats)
	fresh.add("checking", 300*time.Millisecond)
	w = newTestWorker(db, scratch, archive, remote)
	if err := w.publish(context.WithValue(t.Context(), statsKey{}, fresh), run, workerProject, result); err != nil {
		t.Fatal(err)
	}
	got := readStages(t, db, run, workerProject)
	testSample(t, got, "checking", 1, 300, 300)
	if got.delta["publishing"].Samples != 1 || got.delta["settle"].Samples != 1 {
		t.Fatalf("after restart: %v", got.delta)
	}
}

func TestQueueStageBoundaries(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		stats := &stageStats{queued: time.Now()}
		task := ProjectTask{ProjectID: 1, stats: stats, Metadata: &CheckedScratchMetadata{projectID: 1, observedAt: time.Now()}}
		c := Collector{MetadataTTL: time.Hour, State: func(context.Context, int64) (ProjectState, error) { return ProjectState{RepoID: "repo"}, nil }, assetJobs: make(chan assetJob)}
		time.Sleep(100 * time.Millisecond)
		ready := make(chan ProjectTask)
		checked := make(chan error, 1)
		go func() { checked <- c.check(t.Context(), Postgres{}, uuid.Nil, task, ready) }()
		time.Sleep(200 * time.Millisecond)
		handed := <-ready
		if err := <-checked; err != nil {
			t.Fatal(err)
		}
		handed.stats.finishQueue(time.Now())
		ctx := context.WithValue(t.Context(), statsKey{}, stats)
		// Keep the asset in the handoff until a worker is available.
		c.Archive = &archiveFixture{md5: map[string]Object{"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa": {SHA256: "existing"}}}
		go func() { time.Sleep(300 * time.Millisecond); c.assetWorker(c.assetJobs) }()
		_, err := c.sharedAssets(ctx, requestKey{}, "repo", []string{"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg"})
		close(c.assetJobs)
		if err != nil {
			t.Fatal(err)
		}
		testSample(t, stats, "waitQueue", 3, 600, 300)
		testSample(t, stats, "checking", 1, 0, 0)
		testSample(t, stats, "assets", 1, 0, 0)

		cancelled := new(stageStats)
		waitCtx, cancel := context.WithTimeout(context.WithValue(t.Context(), statsKey{}, cancelled), 100*time.Millisecond)
		defer cancel()
		c.assetJobs = make(chan assetJob)
		if _, err = c.sharedAssets(waitCtx, requestKey{}, "repo", []string{"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa.svg"}); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		testSample(t, cancelled, "waitQueue", 1, 100, 100)
	})
}

func TestPublishAndSettleStageTimes(t *testing.T) {
	db, run, scratch, archive, remote := workerWithPorts(t)
	db.SetMaxOpenConns(1)
	if _, err := (Postgres{DB: db}).Claim(t.Context(), run, 1); err != nil {
		t.Fatal(err)
	}
	synctest.Test(t, func(t *testing.T) {
		ctx := context.WithValue(t.Context(), statsKey{}, new(stageStats))
		result := Result{RepoID: "repo", Status: model.CollectionResultInaccessible, ObservedAt: time.Now(), Metadata: json.RawMessage(`{}`)}
		remote.publish = func(id int64, key string, _ json.RawMessage) (catalog.Receipt, error) {
			time.Sleep(200 * time.Millisecond)
			// Hold the connection needed by settlement for another 300 virtual milliseconds.
			conn, err := db.Conn(ctx)
			if err != nil {
				return catalog.Receipt{}, err
			}
			go func() { time.Sleep(300 * time.Millisecond); conn.Close() }()
			return catalog.Receipt{ProjectID: id, RepoID: "repo", PublicationID: key, Status: result.Status, PublishedAt: result.ObservedAt}, nil
		}
		w := newTestWorker(db, scratch, delayedUpload{archive}, remote)
		if err := w.publish(ctx, run, workerProject, result); err != nil {
			t.Fatal(err)
		}
	})
	got := readStages(t, db, run, workerProject)
	// 写元数据和发布请求各耗时 200 毫秒，都属于发布。
	testSample(t, got, "publishing", 1, 400, 400)
	testSample(t, got, "uploading", 0, 0, 0)
	testSample(t, got, "settle", 1, 300, 300)
}

func TestRoundCancellationStopsCheckingClock(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := seedPipelineRound(t, db, 1)
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		c := Collector{MetadataTTL: time.Minute, Archive: &archiveFixture{},
			Publish: func(context.Context, uuid.UUID, int64, Result) error { return nil },
			State: func(ctx context.Context, _ int64) (ProjectState, error) {
				time.Sleep(100 * time.Millisecond)
				cancel()
				time.Sleep(150 * time.Millisecond)
				return ProjectState{}, ctx.Err()
			},
		}
		if err := c.RunRound(ctx, Postgres{DB: db}, run, 1, 1); !errors.Is(err, context.Canceled) {
			t.Fatalf("round cancellation: %v", err)
		}
	})
	testSample(t, readStages(t, db, run, 1), "checking", 1, 100, 100)
}

func TestRolledBackSettlementIsNotCountedOnBudgetRetry(t *testing.T) {
	db, run, scratch, archive, remote := workerWithPorts(t)
	w := newTestWorker(db, scratch, archive, remote)
	ctx := context.WithValue(t.Context(), statsKey{}, new(stageStats))
	if _, err := w.pg.Claim(ctx, run, 1); err != nil {
		t.Fatal(err)
	}
	result := Result{RepoID: "repo", Status: model.CollectionResultInaccessible, ObservedAt: time.Now()}
	remote.publish = func(id int64, key string, _ json.RawMessage) (catalog.Receipt, error) {
		return catalog.Receipt{ProjectID: id, RepoID: "repo", PublicationID: key, Status: result.Status, PublishedAt: result.ObservedAt}, nil
	}
	if _, err := db.Exec(`CREATE FUNCTION reject_settlement() RETURNS trigger LANGUAGE plpgsql AS $$
 BEGIN RAISE EXCEPTION 'settlement rolled back'; END $$;
 CREATE CONSTRAINT TRIGGER reject_settlement AFTER UPDATE ON sync.collection_run_results
 DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.status IN ('inaccessible','failed'))
 EXECUTE FUNCTION reject_settlement()`); err != nil {
		t.Fatal(err)
	}
	for _, err := range []error{w.publish(ctx, run, workerProject, result), w.pg.failTask(ctx, run, workerProject, "TASK_REJECTED")} {
		if err == nil || !strings.Contains(err.Error(), "settlement rolled back") {
			t.Fatalf("expected rollback, got %v", err)
		}
	}
	if err := w.pg.settleBudget(ctx, run, workerProject); err != nil {
		t.Fatal(err)
	}
	got := readStages(t, db, run, workerProject)
	if got.delta["settle"].Samples != 1 || got.delta["publishing"].Samples != 1 {
		t.Fatalf("after budget settlement: %v", got.delta)
	}
}
