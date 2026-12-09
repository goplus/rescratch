package migrations

import (
	"encoding/json"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	archive "github.com/goplus/rescratch/internal/archive"
)

func TestObservationCollectionFacts(t *testing.T) {
	ctx, tx := beginMigrationTest(t)
	for _, name := range []string{"001_mirror.sql", "003_sync.sql", "004_storage_objects.sql", "005_collection_runs_cursor.sql"} {
		execSQL(t, ctx, tx, migrationSQL(t, name))
	}
	execSQL(t, ctx, tx, `
INSERT INTO mirror.collection_runs (run_id,config_path,config_sha256,configured_project_count,status,started_at,requested_rps,worker_count)
VALUES (md5('legacy run')::uuid,'legacy',repeat('a',64),1,'succeeded',now(),1,1);
INSERT INTO mirror.projects (project_id,status_since,first_seen_at,last_observed_at) VALUES (382035329,now(),now(),now());
INSERT INTO mirror.observations (run_id,project_id,observed_at,result) VALUES (md5('legacy run')::uuid,382035329,now(),'error');
SET CONSTRAINTS ALL IMMEDIATE;`)
	execSQL(t, ctx, tx, migrationSQL(t, "006_service_boundaries.sql"))

	var observation archive.Observation
	var missing []byte
	if err := tx.QueryRowContext(ctx, "SELECT collection_status, missing_assets FROM mirror.observations").Scan(&observation.CollectionStatus, &missing); err != nil {
		t.Fatal(err)
	}
	if observation.CollectionStatus != nil || missing != nil {
		t.Fatalf("legacy observation acquired collection facts: %v, %s", observation.CollectionStatus, missing)
	}
	err := tx.QueryRowContext(ctx, `INSERT INTO mirror.observations (project_id,observed_at,result,collection_status,missing_assets)
VALUES (382035329,now(),'error',$1,'[]') RETURNING collection_status, missing_assets`,
		archivebase.ObservationCollectionFailed).Scan(&observation.CollectionStatus, &missing)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(missing, &observation.MissingAssets); err != nil {
		t.Fatal(err)
	}
	if observation.CollectionStatus == nil || *observation.CollectionStatus != archivebase.ObservationCollectionFailed {
		t.Fatal("expected the observation to retain its terminal status")
	}
	if observation.MissingAssets == nil || len(*observation.MissingAssets) != 0 {
		t.Fatal("expected a known empty list of missing assets")
	}
	for _, status := range []archiveapi.CollectionResultStatus{archiveapi.CollectionResultPending, archiveapi.CollectionResultCollecting} {
		execSQL(t, ctx, tx, "SAVEPOINT invalid_status")
		_, err := tx.ExecContext(ctx, `INSERT INTO mirror.observations (project_id,observed_at,result,collection_status)
VALUES (382035329,now(),'error',$1)`, status)
		execSQL(t, ctx, tx, "ROLLBACK TO SAVEPOINT invalid_status")
		requireConstraintError(t, err, "23514", "observations_collection_status_check")
	}
}
