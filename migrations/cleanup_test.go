package migrations

import (
	"errors"
	"testing"

	"github.com/goplus/rescratch/internal/testpostgres"
	"github.com/lib/pq"
)

func TestCleanupMigration(t *testing.T) {
	for _, scenario := range []string{"empty", "legacy views", "retired views", "dependent view"} {
		t.Run(scenario, func(t *testing.T) {
			db := testpostgres.NewThrough(t, ".", "021_request_gate_wait.sql")
			if scenario != "empty" {
				_, err := db.ExecContext(t.Context(), `
INSERT INTO sync.collection_runs(run_id,config_path,configured_project_count,status,started_at,requested_rps,worker_count)
VALUES(md5('cleanup')::uuid,'test',1,'running',now(),1,1);
INSERT INTO sync.collection_run_results(run_id,project_id,status,stage_stats)
VALUES(md5('cleanup')::uuid,100,'pending','{"waitGate":{"samples":1,"totalMs":42,"maxMs":42}}');
INSERT INTO sync.crawl_state(project_id) VALUES(100);
INSERT INTO sync.request_attempts(run_id,project_id,endpoint_kind,target_identifier,requested_at,first_byte_ms,gate_wait_ms,duration_ms,succeeded)
VALUES(md5('cleanup')::uuid,100,'metadata','project:100',now(),10,42,20,true);`)
				if err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "retired views" {
				if _, err := db.ExecContext(t.Context(), migrationSQL(t, "../config/retire-sync-views.sql")); err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "dependent view" {
				if _, err := db.ExecContext(t.Context(), "CREATE VIEW public.old_report AS SELECT run_id FROM mirror.collection_runs"); err != nil {
					t.Fatal(err)
				}
			}
			cleanup := migrationSQL(t, "022_drop_request_gate_wait.sql") + "\n" + migrationSQL(t, "023_drop_crawl_state.sql")
			if scenario == "dependent view" {
				_, err := db.ExecContext(t.Context(), cleanup)
				var dependency *pq.Error
				if !errors.As(err, &dependency) || dependency.Code != "2BP01" {
					t.Fatalf("expected dependent view to block cleanup: %v", err)
				}
				var views int
				var table, column bool
				err = db.QueryRowContext(t.Context(), `SELECT
(SELECT count(*) FROM pg_views WHERE schemaname='mirror'),
to_regclass('sync.crawl_state') IS NOT NULL,
EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='sync' AND table_name='request_attempts' AND column_name='gate_wait_ms')`).Scan(&views, &table, &column)
				if err != nil || views != 6 || !table || !column {
					t.Fatalf("partial cleanup: views=%d table=%v column=%v: %v", views, table, column, err)
				}
				if _, err := db.ExecContext(t.Context(), "DROP VIEW public.old_report"); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db.ExecContext(t.Context(), cleanup); err != nil {
				t.Fatal(err)
			}
			var views int
			var table, column bool
			err := db.QueryRowContext(t.Context(), `SELECT
(SELECT count(*) FROM pg_views WHERE schemaname='mirror'),
to_regclass('sync.crawl_state') IS NOT NULL,
EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='sync' AND table_name='request_attempts' AND column_name='gate_wait_ms')`).Scan(&views, &table, &column)
			if err != nil || views != 0 || table || column {
				t.Fatalf("cleanup: views=%d table=%v column=%v: %v", views, table, column, err)
			}
			if scenario != "empty" {
				var duration, firstByte, wait int
				err := db.QueryRowContext(t.Context(), `SELECT a.duration_ms,a.first_byte_ms,(r.stage_stats->'waitGate'->>'totalMs')::int
FROM sync.request_attempts a JOIN sync.collection_run_results r USING(run_id,project_id)
WHERE a.run_id=md5('cleanup')::uuid`).Scan(&duration, &firstByte, &wait)
				if err != nil || duration != 20 || firstByte != 10 || wait != 42 {
					t.Fatalf("audit/stage statistics changed: %d/%d/%d: %v", duration, firstByte, wait, err)
				}
			}
		})
	}
}
