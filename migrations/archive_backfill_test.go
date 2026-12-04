package migrations

import (
	"strings"
	"testing"

	"github.com/google/uuid"
	"github.com/lib/pq"
)

func TestServiceMigrationPreservesArchive(t *testing.T) {
	ctx, tx := beginMigrationTest(t)
	for _, name := range []string{"001_mirror.sql", "003_sync.sql", "004_storage_objects.sql", "005_collection_runs_cursor.sql"} {
		execSQL(t, ctx, tx, migrationSQL(t, name))
	}

	// Three observations of two versions. The first observation lacked an asset which was later recovered.
	execSQL(t, ctx, tx, `
INSERT INTO mirror.collection_runs(run_id,config_path,config_sha256,configured_project_count,status,started_at,requested_rps,worker_count)
SELECT md5(i::text)::uuid,'test',repeat('f',64),1,'succeeded',now(),1,1 FROM generate_series(1,3) i;
INSERT INTO mirror.repositories(repo_id) VALUES ('scratch-42');
INSERT INTO mirror.repository_commits(repo_id,commit_id,operation_id,mode,tree_digest,files)
SELECT 'scratch-42','c'||i,'op'||i,'main',repeat('c',64),'[]' FROM generate_series(1,3) i;
UPDATE mirror.repositories SET main_commit_id='c3';
INSERT INTO mirror.projects(project_id,repo_id,current_version_id,status_since,first_seen_at,last_observed_at)
VALUES(42,'scratch-42',repeat('a',64),now(),now(),now());
INSERT INTO mirror.blobs(blob_kind,hash_algorithm,content_hash,object_key,byte_size,first_seen_at,last_seen_at,last_verified_at)
VALUES('project','sha256',repeat('a',64),'a',6,now(),now(),now()),('project','sha256',repeat('b',64),'b',8,now(),now(),now()),
      ('asset','md5',md5('asset'),'asset',4,now(),now(),'2026-01-03'),('asset','md5',md5('unchecked'),'unchecked',4,now(),now(),NULL);
INSERT INTO mirror.project_versions(project_id,version_id,repo_id,commit_id,format,byte_size,project_blob_id,first_seen_at,complete)
VALUES(42,repeat('a',64),'scratch-42','c3','scratch3_json',6,1,now(),true),(42,repeat('b',64),'scratch-42','c2','scratch3_json',8,2,now(),true);
INSERT INTO mirror.observations(project_id,run_id,observed_at,result,version_id,repo_id,commit_id)
SELECT 42,md5(i::text)::uuid,date '2026-01-01'+i-1,'ok',repeat(CASE WHEN i=2 THEN 'b' ELSE 'a' END,64),'scratch-42','c'||i
FROM generate_series(1,3) i;
INSERT INTO mirror.collection_run_results(run_id,project_id,observation_id,status,missing_asset_count,missing_assets,finished_at)
SELECT run_id,project_id,observation_id,CASE WHEN observation_id=1 THEN 'partial' ELSE 'complete' END,
  CASE WHEN observation_id=1 THEN 1 ELSE 0 END,CASE WHEN observation_id=1 THEN jsonb_build_array(jsonb_build_object('md5ext',md5('asset')||'.svg','reason','missing')) ELSE '[]'::jsonb END,now()
FROM mirror.observations;
INSERT INTO mirror.version_history(project_id,version_id,previous_version_id,observed_at,reason,observation_id)
SELECT 42,version_id,lag(version_id) OVER(ORDER BY observation_id),observed_at,
 CASE observation_id WHEN 1 THEN 'first_seen' WHEN 2 THEN 'content_changed' ELSE 'content_reverted' END,observation_id FROM mirror.observations;
INSERT INTO mirror.project_attribute_history(project_id,valid_from,valid_to,title,metadata_hash,source_observation_id)
VALUES(42,'2026-01-01','2026-01-03','old title',repeat('a',64),1),(42,'2026-01-03',NULL,'new title',repeat('b',64),3);
INSERT INTO mirror.project_metric_history(project_id,valid_from,valid_to,views,source_observation_id)
VALUES(42,'2026-01-01','2026-01-03',0,1),(42,'2026-01-03',NULL,5,3);
SET CONSTRAINTS ALL IMMEDIATE;`)
	legacy := pq.QuoteIdentifier("legacy_" + strings.ReplaceAll(uuid.NewString(), "-", ""))
	execSQL(t, ctx, tx, "CREATE ROLE "+legacy+"; GRANT USAGE ON SCHEMA mirror TO "+legacy+"; GRANT SELECT (project_id) ON mirror.collection_run_results TO "+legacy)
	execSQL(t, ctx, tx, migrationSQL(t, "006_service_boundaries.sql"))
	backfill := migrationSQL(t, "007_backfill_archive_facts.sql")
	execSQL(t, ctx, tx, backfill)
	// Rerunning the backfill must not rewrite an old observation using newer collection results.
	execSQL(t, ctx, tx, `UPDATE sync.collection_run_results SET status='complete',missing_asset_count=0,missing_assets='[]' WHERE observation_id=1`)
	execSQL(t, ctx, tx, backfill)

	checks := map[string]string{
		"version switches": `SELECT string_agg(h.reason||':'||o.commit_id,',' ORDER BY h.observation_id)='first_seen:c1,content_changed:c2,content_reverted:c3'
 FROM mirror.version_history h JOIN mirror.observations o USING(observation_id)`,
		"current version": `SELECT v.version_id=repeat('a',64) AND v.commit_id='c3' FROM mirror.projects p JOIN mirror.project_versions v
 ON (v.project_id,v.version_id)=(p.project_id,p.current_version_id) WHERE p.project_id=42`,
		"original facts": `SELECT NOT observed_complete AND NOT files_complete AND missing_assets->0->>'reason'='missing'
 AND attributes->>'title'='old title' AND metrics->>'views'='0' AND metrics->>'comments' IS NULL FROM mirror.observations WHERE observation_id=1`,
		"later facts": `SELECT observed_complete AND files_complete AND missing_assets='[]' AND attributes->>'title'='new title' AND metrics->>'views'='5'
 FROM mirror.observations WHERE observation_id=3`,
		"verified digest only": `SELECT count(*)=1 AND bool_and(verified_at='2026-01-03' AND digest=md5('asset')) FROM mirror.blob_digests`,
	}
	for name, query := range checks {
		var ok bool
		if err := tx.QueryRowContext(ctx, query).Scan(&ok); err != nil || !ok {
			t.Fatalf("%s: %v", name, err)
		}
	}

	// A CLI publication needs no Sync run. Different publishers may use the same external identifiers.
	execSQL(t, ctx, tx, `INSERT INTO mirror.observations(project_id,observed_at,result,publisher_id,publication_id,run_id)
 VALUES(42,now(),'error','cli','one',NULL),(42,now(),'error','sync-one','one',md5('1')::uuid),(42,now(),'error','sync-two','one',md5('1')::uuid)`)
	execSQL(t, ctx, tx, "SET LOCAL ROLE "+legacy)
	var rows int
	if err := tx.QueryRowContext(ctx, "SELECT count(project_id) FROM mirror.collection_run_results").Scan(&rows); err != nil || rows != 3 {
		t.Fatalf("legacy column grant: %d, %v", rows, err)
	}
	for _, statement := range []string{
		"SELECT attempt_count FROM mirror.collection_run_results",
		"UPDATE mirror.collection_run_results SET attempt_count=0",
	} {
		execSQL(t, ctx, tx, "SAVEPOINT check_denied")
		_, err := tx.ExecContext(ctx, statement)
		execSQL(t, ctx, tx, "ROLLBACK TO SAVEPOINT check_denied")
		requireConstraintError(t, err, "42501", "")
	}
}
