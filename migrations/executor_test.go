package migrations

import (
	"testing"

	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestExecutorRuntimeMigration(t *testing.T) {
	db := testpostgres.NewThrough(t, ".", "028_scheduler_retry.sql")
	if _, err := db.ExecContext(t.Context(), migrationSQL(t, "029_executor_runtime.sql")); err != nil {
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
