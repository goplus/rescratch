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
