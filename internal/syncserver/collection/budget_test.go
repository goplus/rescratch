package collection

import (
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/internal/testpostgres"
)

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

	if err := db.QueryRow(`SELECT status,coalesce(error_code,''),coalesce(last_failure_reason,''),finished_at IS NOT NULL
 FROM sync.collection_run_results WHERE run_id=$1 AND project_id=9`, run).
		Scan(&status, &code, &reason, &finished); err != nil {
		t.Fatal(err)
	}
	if status != "failed" || code != "COLLECTION_BUDGET_EXCEEDED" || reason != "PROJECT_BUDGET_EXCEEDED" || !finished {
		t.Fatalf("unplanned project: status=%s code=%s reason=%s finished=%t", status, code, reason, finished)
	}
}
