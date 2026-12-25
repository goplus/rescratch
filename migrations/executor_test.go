package migrations

import (
	"testing"

	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestExecutorRuntimeMigration(t *testing.T) {
	db := testpostgres.NewThrough(t, ".", "028_scheduler_retry.sql")
	if _, err := db.ExecContext(t.Context(), migrationSQL(t, "038_executor_runtime.sql")); err != nil {
		t.Fatal(err)
	}
	var dispatch, checkpoint, report bool
	err := db.QueryRowContext(t.Context(), `
SELECT
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='sync' AND table_name='collection_runs' AND column_name='dispatch_id'),
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='sync' AND table_name='collection_runs' AND column_name='checkpoint'),
    EXISTS (SELECT 1 FROM information_schema.columns WHERE table_schema='sync' AND table_name='collection_runs' AND column_name='report_status')`).Scan(&dispatch, &checkpoint, &report)
	if err != nil || !dispatch || !checkpoint || !report {
		t.Fatalf("Executor run columns: dispatch=%v checkpoint=%v report=%v: %v", dispatch, checkpoint, report, err)
	}
	var singleRound bool
	if err := db.QueryRowContext(t.Context(), `SELECT EXISTS (
        SELECT 1 FROM pg_indexes
        WHERE schemaname='sync' AND indexname='collection_runs_one_running_idx')`).Scan(&singleRound); err != nil || !singleRound {
		t.Fatalf("legacy single-round index missing: %v", err)
	}
}

// 旧轮次无论在升级前还是升级后创建，都不能被 Executor 轮询。验证历史预览版的列默认值和索引。
func TestExecutorMigrationIsolatesLegacyRuns(t *testing.T) {
	db := testpostgres.NewThrough(t, ".", "006_service_boundaries.sql")
	ctx := t.Context()
	exec := func(query string) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query); err != nil {
			t.Fatal(err)
		}
	}
	const legacy = `INSERT INTO sync.collection_runs
		(run_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count)
		VALUES(gen_random_uuid(),'fixed-list',1,'running',now(),1,1)`
	exec(legacy)
	exec(`ALTER TABLE sync.collection_runs ADD COLUMN report_status text NOT NULL DEFAULT 'pending';
		CREATE INDEX collection_runs_report_pending_idx ON sync.collection_runs (started_at, run_id) WHERE report_status <> 'sent'`)
	upgrade := migrationSQL(t, "038_executor_runtime.sql")
	exec(upgrade)
	if _, err := db.ExecContext(ctx, legacy); err == nil {
		t.Fatal("Executor 不应同时开启两轮采集")
	}
	exec(`UPDATE sync.collection_runs SET status='succeeded',finished_at=now()`)
	exec(legacy)
	exec(`INSERT INTO sync.collection_runs
		(run_id,dispatch_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count,report_status)
		SELECT gen_random_uuid(), gen_random_uuid(), 'executor', 1, state, now(), 1, 1, report
		FROM (VALUES ('executing',null),('executing',null),('succeeded','pending'),('failed','failed'),('cancelled','sent')) AS t(state,report)`)
	exec(upgrade)
	var legacyCount, pending, executing int
	err := db.QueryRowContext(ctx, `SELECT
		count(*) FILTER (WHERE dispatch_id IS NULL AND report_status IS NULL),
		count(*) FILTER (WHERE report_status IN ('pending','failed')),
		count(*) FILTER (WHERE status='executing')
		FROM sync.collection_runs`).Scan(&legacyCount, &pending, &executing)
	if err != nil || legacyCount != 2 || pending != 2 || executing != 2 {
		t.Fatalf("旧轮次=%d，待回报=%d，在执行=%d，错误=%v", legacyCount, pending, executing, err)
	}
	for _, bad := range []string{
		"UPDATE sync.collection_runs SET report_status='pending' WHERE dispatch_id IS NULL",
		"UPDATE sync.collection_runs SET status='executing' WHERE dispatch_id IS NULL",
		"UPDATE sync.collection_runs SET status='running' WHERE dispatch_id IS NOT NULL",
	} {
		if _, err := db.ExecContext(ctx, bad); err == nil {
			t.Errorf("不应接受混合状态 %s", bad)
		}
	}
}
