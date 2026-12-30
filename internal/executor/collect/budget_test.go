package collect

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestDirectPublishUsesProjectBudget(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := seedPipelineRound(t, db, 1)
	server := httptest.NewTLSServer(http.NotFoundHandler())
	defer server.Close()
	c := pipelineCollector(t, db, server, &archiveFixture{})
	c.ProjectBudget = time.Second
	c.Publisher = publishFunc(func(ctx context.Context, _ uuid.UUID, _ int64, _ Result) error {
		if _, ok := ctx.Deadline(); !ok {
			return errors.New("publish missing project deadline")
		}
		<-ctx.Done()
		return ctx.Err()
	})
	if err := c.RunRound(t.Context(), Postgres{DB: db}, run, 1, 1); err != nil {
		t.Fatal(err)
	}
	var code string
	if err := db.QueryRow("SELECT error_code FROM sync.collection_run_results WHERE run_id=$1", run).Scan(&code); err != nil || code != "COLLECTION_BUDGET_EXCEEDED" {
		t.Fatalf("code=%q error=%v", code, err)
	}
	ctx, cancel := withBudget(t.Context(), time.Now().Add(-time.Second))
	defer cancel()
	if err := budgetError(ctx, nil); err != nil {
		t.Fatalf("successful operation reported %v", err)
	}
}

type waitingAssetArchive struct {
	Archive
	started chan struct{}
	calls   atomic.Int32
}

func (a *waitingAssetArchive) Check(ctx context.Context, _, _, _ string) (Object, bool, error) {
	if a.calls.Add(1) == 1 {
		close(a.started)
	}
	<-ctx.Done()
	return Object{}, false, ctx.Err()
}

func TestSharedAssetsStopOnProjectCancellation(t *testing.T) {
	archive := waitingAssetArchive{started: make(chan struct{})}
	c := Collector{Archive: &archive, assetJobs: make(chan assetJob, 2)}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	workerDone := make(chan struct{})
	go func() {
		c.assetWorker(c.assetJobs)
		close(workerDone)
	}()
	go func() {
		<-archive.started
		cancel()
	}()
	_, err := c.assets(ctx, scratch.RequestKey{}, "repo", []string{
		"00000000000000000000000000000000.svg", "11111111111111111111111111111111.svg",
	})
	close(c.assetJobs)
	<-workerDone
	if !errors.Is(err, context.Canceled) || archive.calls.Load() != 1 {
		t.Fatalf("cancelled asset collection: error=%v checks=%d", err, archive.calls.Load())
	}
}

// 时间预算耗尽时，只有当前作品结算：有计划的作品退回重放，其余记终态原因码。
func TestSettleBudgetKeepsPlanAndFailsUnplanned(t *testing.T) {
	db := testpostgres.New(t, "../../../migrations")
	run := uuid.New()
	if _, err := db.Exec(`INSERT INTO sync.collection_runs(run_id,config_path,status,started_at,configured_project_count,requested_rps,worker_count)
 VALUES($1,'test','running',now(),2,1,1)`, run); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sync.collection_run_results(run_id,project_id,status,phase,attempt_count,started_at)
 VALUES($1,8,'collecting','publishing',2,now()-interval '1 hour'),($1,9,'collecting','uploading',1,now()-interval '1 hour')`, run); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sync.sync_commit_plans(run_id,project_id,repo_id,operation_id,publication_id,request,publication)
 VALUES($1,8,'scratch-8','fixed-key','fixed-key','{}','{}')`, run); err != nil {
		t.Fatal(err)
	}
	pg := Postgres{DB: db, RetryBackoff: 5 * time.Second}
	if _, err := db.Exec("UPDATE sync.collection_run_results SET retry_after=now()+interval '1 hour' WHERE run_id=$1 AND project_id=9", run); err != nil {
		t.Fatal(err)
	}
	for _, project := range []int64{8, 9} {
		if err := pg.settleTaskFailure(t.Context(), run, project, errProjectBudgetExceeded); err != nil {
			t.Fatal(err)
		}
	}

	var status, phase, code, reason, retrySet string
	var planned bool
	var finished bool
	if err := db.QueryRow(`SELECT status,coalesce(phase,''),coalesce(error_code,''),coalesce(last_failure_reason,''),
 coalesce((retry_after > now())::text,'false'),finished_at IS NOT NULL,
 EXISTS(SELECT 1 FROM sync.sync_commit_plans p WHERE p.run_id=$1 AND p.project_id=8)
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=8`, run).
		Scan(&status, &phase, &code, &reason, &retrySet, &finished, &planned); err != nil {
		t.Fatal(err)
	}
	if status != "pending" || phase != "" || code != "" || reason != "" || retrySet != "true" || finished || !planned {
		t.Fatalf("planned project: status=%s phase=%s code=%s reason=%s retry=%s finished=%t plan=%t",
			status, phase, code, reason, retrySet, finished, planned)
	}

	var retryCleared bool
	if err := db.QueryRow(`SELECT status,coalesce(error_code,''),coalesce(last_failure_reason,''),finished_at IS NOT NULL,retry_after IS NULL
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=9`, run).
		Scan(&status, &code, &reason, &finished, &retryCleared); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || code != "COLLECTION_BUDGET_EXCEEDED" || reason != "PROJECT_BUDGET_EXCEEDED" || !finished || !retryCleared {
		t.Fatalf("unplanned project: status=%s code=%s reason=%s finished=%t", status, code, reason, finished)
	}
}
