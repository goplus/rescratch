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
	execSQL(t, ctx, tx, migrationSQL(t, "027_discovery.sql"))
	execSQL(t, ctx, tx, "ROLLBACK TO SAVEPOINT before_discovery")
	var exists bool
	if err := tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname='discovery')`).Scan(&exists); err != nil || exists {
		t.Fatalf("migration escaped caller transaction: %v, %v", exists, err)
	}
}

func TestDiscoveryHistoryBackfill(t *testing.T) {
	ctx, tx := beginMigrationTest(t)
	execSQL(t, ctx, tx, migrationSQL(t, "027_discovery.sql"))
	execSQL(t, ctx, tx, `INSERT INTO discovery.inbox(event_id,task_id,result_ref,task_status,facts,processed_at) VALUES
 ('a','task','ref','succeeded','{"version":1,"occurred_at":"2026-12-01T00:00:00Z","items":[{"Outcome":"save_failed"},{"Outcome":"unknown"}]}',now()),
 ('b','task','ref','succeeded','{"version":1,"occurred_at":"2026-12-01T00:00:00Z"}',now()),
 ('c','other','ref','succeeded','{"version":1,"occurred_at":"2026-12-01T00:00:00Z","items":[{"Outcome":"inaccessible"}]}',now()),
 ('d','pending','ref','succeeded','{"version":1,"conflict":true}',NULL)`)
	execSQL(t, ctx, tx, migrationSQL(t, "028_discovery_history.sql"))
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
