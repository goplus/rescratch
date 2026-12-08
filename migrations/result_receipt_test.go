package migrations

import (
	"testing"

	runmodel "github.com/goplus/rescratch/internal/syncserver/run"
)

func TestCollectionResultRetainsPublicationReceipt(t *testing.T) {
	ctx, tx := beginMigrationTest(t)
	for _, name := range []string{"001_mirror.sql", "003_sync.sql", "004_storage_objects.sql", "005_collection_runs_cursor.sql"} {
		execSQL(t, ctx, tx, migrationSQL(t, name))
	}
	execSQL(t, ctx, tx, `
INSERT INTO mirror.collection_runs (run_id, config_path, config_sha256, configured_project_count, status, started_at, requested_rps, worker_count)
VALUES (md5('legacy run')::uuid, 'legacy', repeat('a', 64), 1, 'running', now(), 1, 1);
INSERT INTO mirror.collection_run_results (run_id, project_id, status)
VALUES (md5('legacy run')::uuid, 382035329, 'collecting');
SET CONSTRAINTS ALL IMMEDIATE;`)
	execSQL(t, ctx, tx, migrationSQL(t, "006_service_boundaries.sql"))

	var result runmodel.CollectionRunResult
	if err := tx.QueryRowContext(ctx, "SELECT receipt_json FROM sync.collection_run_results").Scan(&result.ReceiptJSON); err != nil {
		t.Fatal(err)
	}
	if result.ReceiptJSON != nil {
		t.Fatal("expected the migrated result to have no receipt")
	}

	var original string
	err := tx.QueryRowContext(ctx, `
INSERT INTO sync.sync_commit_plans (run_id, project_id, repo_id, operation_id, request, publication, receipt_json)
VALUES (md5('legacy run')::uuid, 382035329, 'repo', 'publish', '{}', '{}',
        '{"historyId":301,"sourceModifiedAt":"2026-12-04T01:58:00Z"}')
RETURNING receipt_json`).Scan(&original)
	if err != nil {
		t.Fatal(err)
	}
	execSQL(t, ctx, tx, `
UPDATE sync.collection_run_results AS result
SET receipt_json = plan.receipt_json, status = 'complete', finished_at = now()
FROM sync.sync_commit_plans AS plan
WHERE (result.run_id, result.project_id) = (plan.run_id, plan.project_id);
DELETE FROM sync.sync_commit_plans;`)
	if err := tx.QueryRowContext(ctx, "SELECT receipt_json FROM sync.collection_run_results").Scan(&result.ReceiptJSON); err != nil {
		t.Fatal(err)
	}
	if result.ReceiptJSON == nil || string(*result.ReceiptJSON) != original {
		t.Fatalf("expected the result to retain the published receipt %s", original)
	}

	_, err = tx.ExecContext(ctx, "UPDATE sync.collection_run_results SET receipt_json = '[]'")
	requireConstraintError(t, err, "23514", "collection_run_results_receipt_json_check")
}
