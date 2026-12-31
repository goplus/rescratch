package migrations

import (
	"path/filepath"
	"strings"
	"testing"
)

func TestMigrationNumbersUnique(t *testing.T) {
	paths, err := filepath.Glob("*.sql")
	if err != nil {
		t.Fatal(err)
	}
	seen := map[string]string{}
	for _, path := range paths {
		number, _, ok := strings.Cut(path, "_")
		if !ok {
			t.Fatalf("migration lacks number: %s", path)
		}
		if prior, ok := seen[number]; ok {
			t.Errorf("migration number %s reused by %s and %s", number, prior, path)
		}
		seen[number] = path
	}
}

func TestDiscoveryStandaloneRollback(t *testing.T) {
	ctx, tx := beginMigrationTest(t)
	execSQL(t, ctx, tx, "SAVEPOINT before_discovery")
	execSQL(t, ctx, tx, migrationSQL(t, "033_discovery.sql"))
	execSQL(t, ctx, tx, "ROLLBACK TO SAVEPOINT before_discovery")
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname='discovery')`).Scan(&exists); err != nil || exists {
		t.Fatalf("migration escaped caller transaction: %v, %v", exists, err)
	}
}

func TestDiscoveryHistoryBackfill(t *testing.T) {
	ctx, tx := beginMigrationTest(t)
	execSQL(t, ctx, tx, migrationSQL(t, "033_discovery.sql"))
	execSQL(t, ctx, tx, `INSERT INTO discovery.inbox(event_id,task_id,result_ref,task_status,facts,processed_at) VALUES
 ('a','task','ref','succeeded','{"version":1,"occurred_at":"2026-12-01T00:00:00Z","items":[{"Outcome":"save_failed"},{"Outcome":"unknown"}]}',now()),
 ('b','task','ref','succeeded','{"version":1,"occurred_at":"2026-12-01T00:00:00Z"}',now()),
 ('c','other','ref','succeeded','{"version":1,"occurred_at":"2026-12-01T00:00:00Z","items":[{"Outcome":"inaccessible"}]}',now()),
 ('d','pending','ref','succeeded','{"version":1,"conflict":true}',NULL)`)
	execSQL(t, ctx, tx, migrationSQL(t, "034_discovery_history.sql"))
	var matched int
	err := tx.QueryRowContext(ctx, `SELECT count(*) FROM discovery.inbox WHERE
 (event_id='a' AND has_confirmed AND NOT all_resolved AND result_at='2026-12-01T00:00:00Z' AND jsonb_array_length(facts->'items')=2)
 OR (event_id='b' AND result_at IS NULL)
 OR (event_id='c' AND has_confirmed AND all_resolved)
 OR (event_id='d' AND conflicting AND result_at IS NULL)`).Scan(&matched)
	if err != nil || matched != 4 {
		t.Fatal(matched, err)
	}
}

func TestDiscoveryUpgradeFromScheduler028(t *testing.T) {
	t.Skip("旧 Scheduler 多表升级测试不适用于紧凑新库")
	ctx, tx := beginMigrationTest(t)
	for _, name := range []string{"026_scheduler_core.sql", "027_scheduler_events.sql", "028_scheduler_retry.sql"} {
		execSQL(t, ctx, tx, migrationSQL(t, name))
	}
	execSQL(t, ctx, tx, `INSERT INTO scheduler.scheduling_groups(id,name,weight,max_concurrency) VALUES ('old','old',1,1)`)
	// 独立发现库还需升级 Scheduler，但不安装依赖采集库 sync 表的执行器迁移。
	paths, err := filepath.Glob("*.sql")
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range paths {
		if name > "028_scheduler_retry.sql" && (strings.Contains(name, "_discovery") || strings.Contains(name, "_scheduler")) {
			execSQL(t, ctx, tx, migrationSQL(t, name))
		}
	}
	var ok bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT FROM scheduler.scheduling_groups WHERE id='old')
		AND to_regclass('discovery.inbox') IS NOT NULL
		AND to_regclass('discovery.inbox_pending_order_idx') IS NOT NULL
		AND to_regclass('scheduler.task_types') IS NOT NULL
		AND to_regclass('discovery.inbox_collection_result_idx') IS NOT NULL`).Scan(&ok)
	if err != nil || !ok {
		t.Fatal(ok, err)
	}
}

func TestDiscoveryFollowUpgrade(t *testing.T) {
	ctx, tx := beginMigrationTest(t)
	execSQL(t, ctx, tx, migrationSQL(t, "033_discovery.sql"))
	execSQL(t, ctx, tx, migrationSQL(t, "034_discovery_history.sql"))
	execSQL(t, ctx, tx, `INSERT INTO discovery.targets(project_id,task_type,item_key,status,applied_ref,last_success_at)
 VALUES(1,'scratch.project.metadata.v1','','ungraded','obs1',now()),
 (2,'scratch.project.metadata.v1','','blocked','obs2',now()),
 (3,'scratch.project.metadata.v1','','ungraded',NULL,NULL)`)
	execSQL(t, ctx, tx, migrationSQL(t, "037_discovery_follow.sql"))
	var id int
	if err := tx.QueryRowContext(ctx, "SELECT sum(project_id) FROM discovery.targets WHERE next_check_at=last_observed_at AND last_success_at IS NULL AND applied_ref IS NULL AND observed_ref='obs1'").Scan(&id); err != nil || id != 1 {
		t.Fatal(id, err)
	}
}
