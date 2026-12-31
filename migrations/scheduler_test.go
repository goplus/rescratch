package migrations

import (
	"testing"

	"github.com/goplus/rescratch/internal/testpostgres"
)

func TestSchedulerStandalone(t *testing.T) {
	ctx, tx := beginMigrationTest(t)
	execSQL(t, ctx, tx, migrationSQL(t, "026_scheduler_core.sql"))
	var count int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM pg_tables WHERE schemaname='scheduler'`).Scan(&count); err != nil || count != 8 {
		t.Fatal(count, err)
	}
	execSQL(t, ctx, tx, `
        INSERT INTO scheduler.scheduling_groups(id,name,weight,max_concurrency) VALUES ('g','group',1,1);
        INSERT INTO scheduler.executors(id,name,endpoint,task_types,max_concurrency) VALUES ('e','node','local','{test.v1}',1);
        INSERT INTO scheduler.tasks(submitter,work_key,task_type,input_digest,payload,group_id,expected_value,eligible_at)
        VALUES ('site','key','test.v1',repeat('a',64),'{}','g',0,now());`)
	execSQL(t, ctx, tx, `INSERT INTO scheduler.events(task_id,event_type,payload)
    SELECT id,'task_submitted','{}' FROM scheduler.tasks`)
	execSQL(t, ctx, tx, migrationSQL(t, "027_scheduler_events.sql"))
	execSQL(t, ctx, tx, migrationSQL(t, "028_scheduler_retry.sql"))
	var submitter string
	if err := tx.QueryRowContext(ctx, "SELECT submitter FROM scheduler.events").Scan(&submitter); err != nil || submitter != "site" {
		t.Fatal(submitter, err)
	}
	var indexReady bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS (
        SELECT 1 FROM pg_indexes WHERE schemaname='scheduler' AND tablename='events' AND indexname='events_unpublished_idx'
        AND indexdef LIKE '%(sequence) WHERE (published_at IS NULL)%')`).Scan(&indexReady); err != nil || !indexReady {
		t.Fatal("missing pending event index", err)
	}
	const attempt = `INSERT INTO scheduler.task_attempts
        (task_id,executor_id,attempt_no,dispatch_id,lease_id,status,effective_usage,effective_duration_ms,reserved_usage,reservation_refs)
        SELECT id,'e',$1,gen_random_uuid(),gen_random_uuid(),'unknown','{}',1,'{}','[]' FROM scheduler.tasks`
	if _, err := tx.ExecContext(ctx, attempt, 1); err != nil {
		t.Fatal(err)
	}
	execSQL(t, ctx, tx, "SAVEPOINT competing_attempt")
	_, err := tx.ExecContext(ctx, attempt, 2)
	execSQL(t, ctx, tx, "ROLLBACK TO SAVEPOINT competing_attempt")
	requireConstraintError(t, err, "23505", "attempts_unsettled_idx")
	execSQL(t, ctx, tx, `UPDATE scheduler.task_attempts SET status='failed', settled_at=now()`)
	if _, err := tx.ExecContext(ctx, attempt, 2); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{`[]`, `null`, `{"cpu_millis":2}`, `{"worker_ms":-1}`, `{"upload_bytes":0.1}`, `{"http_requests":null}`, `{"download_bytes":9223372036854775808}`} {
		execSQL(t, ctx, tx, "SAVEPOINT invalid_usage")
		_, err := tx.ExecContext(ctx, "UPDATE scheduler.tasks SET estimated_usage=$1", bad)
		execSQL(t, ctx, tx, "ROLLBACK TO SAVEPOINT invalid_usage")
		requireConstraintError(t, err, "23514", "tasks_estimated_usage_check")
	}
}

func TestSchedulerUpgrade(t *testing.T) {
	db := testpostgres.NewThrough(t, ".", "025_root_comments.sql")
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, migrationSQL(t, "026_scheduler_core.sql")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, migrationSQL(t, "027_scheduler_events.sql")); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, migrationSQL(t, "028_scheduler_retry.sql")); err != nil {
		t.Fatal(err)
	}
	var queued int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM scheduler.tasks`).Scan(&queued); err != nil || queued != 0 {
		t.Fatal(queued, err)
	}
}

func TestDropScheduleSubmissionsRequiresReconciliation(t *testing.T) {
	db := testpostgres.NewThrough(t, ".", "020_schedule_submissions.sql")
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, `INSERT INTO sync.schedule_submissions
        (requested_by,client_request_id,status,attempt_count,started_at,updated_at,error_code)
        VALUES ('scheduler','legacy','unknown',1,now(),now(),'SYNC_OUTCOME_UNCONFIRMED')`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, migrationSQL(t, "042_drop_schedule_submissions.sql")); err == nil {
		t.Fatal("dropped table with unresolved submission")
	}
	if _, err := db.ExecContext(ctx, `UPDATE sync.schedule_submissions SET status='failed'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, migrationSQL(t, "042_drop_schedule_submissions.sql")); err != nil {
		t.Fatal(err)
	}
	var exists bool
	if err := db.QueryRowContext(ctx, `SELECT to_regclass('sync.schedule_submissions') IS NOT NULL`).Scan(&exists); err != nil || exists {
		t.Fatal(exists, err)
	}
}

func TestAssetCollectionUpgrade(t *testing.T) {
	db := testpostgres.NewThrough(t, ".", "046_discovery_retry.sql")
	ctx := t.Context()
	if _, err := db.ExecContext(ctx, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,generation,checkpoint,next_check_at)
 VALUES (7,'scratch.asset.repair.v1','file','active',1,'{"Round":1}',now());
 INSERT INTO discovery.submissions(work_key,target_id,generation,spec,estimate)
 SELECT 'old',target_id,1,'{"work_key":"old","submitter":"scratch","task_type":"scratch.asset.repair.v1","group":"scratch-repair","payload":{"project_id":7},"eligible_at":"2026-01-01T00:00:00Z","expected_value":1,"estimated_usage":{"http_requests":1,"download_bytes":1,"upload_bytes":1,"worker_ms":1}}','{}'
 FROM discovery.targets WHERE project_id=7`); err != nil {
		t.Fatal(err)
	}
	upgrade := migrationSQL(t, "047_asset_collect.sql")
	if _, err := db.ExecContext(ctx, upgrade); err == nil {
		t.Fatal("upgraded with unsettled repair")
	}
	if _, err := db.ExecContext(ctx, `UPDATE discovery.submissions SET task_id='old',applied_at=now(),outcome='saved' WHERE work_key='old'`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, upgrade); err != nil {
		t.Fatal(err)
	}
	var preserved bool
	if err := db.QueryRowContext(ctx, `SELECT t.task_type='scratch.asset.collect.v2' AND t.checkpoint->>'Round'='1' AND s.spec->>'task_type'='scratch.asset.repair.v1' FROM discovery.targets t JOIN discovery.submissions s USING(target_id) WHERE work_key='old'`).Scan(&preserved); err != nil || !preserved {
		t.Fatal(preserved, err)
	}
}

func TestCompactRequeuesOnlyUnclaimedTasks(t *testing.T) {
	db := testpostgres.NewThrough(t, ".", "055_scheduler_pull_identity.sql")
	ctx := t.Context()
	// 模拟紧凑版切换前，预调度项与有效租约并存。
	if _, err := db.ExecContext(ctx, `
 ALTER TABLE scheduler.tasks DROP CONSTRAINT tasks_group_id_fkey;
 ALTER TABLE scheduler.tasks ADD COLUMN lease_id uuid, ADD COLUMN lease_expires_at timestamptz;
 INSERT INTO scheduler.tasks(submitter,work_key,task_type,input_digest,payload,group_id,expected_value,eligible_at,status,lease_id,lease_expires_at)
 SELECT 'site',state,'kind',repeat('a',64),'{}','g',1,now(),state,'12345678-1234-1234-1234-123456789abc',
 CASE WHEN state='leased' THEN now()+interval '1 hour' END FROM unnest(ARRAY['leased','ready']) state`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, migrationSQL(t, "999_scheduler_compact.sql")); err != nil {
		t.Fatal(err)
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM scheduler.tasks WHERE
 (work_key='ready' AND status='queued' AND lease_id IS NULL) OR
 (work_key='leased' AND status='leased' AND lease_id='12345678-1234-1234-1234-123456789abc' AND lease_expires_at>now())`).Scan(&count); err != nil || count != 2 {
		t.Fatal(count, err)
	}
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM information_schema.columns WHERE table_schema='scheduler' AND table_name='tasks'
 AND column_name IN ('ready_sequence','ready_at','pull_receipts','pull_receipts_until','result_delivered_at')`).Scan(&count); err != nil || count != 0 {
		t.Fatal(count, err)
	}
}
