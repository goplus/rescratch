package migrations

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
)

func TestStorageMigrationLegacyBlobCheck(t *testing.T) {
	const migration = "002_storage.sql"
	t.Run("rejects a renamed check", func(t *testing.T) {
		ctx, tx := beginMigrationTest(t)
		execSQL(t, ctx, tx, migrationSQL(t, "001_mirror.sql"))
		execSQL(t, ctx, tx, `ALTER TABLE mirror.blobs
			RENAME CONSTRAINT blobs_blob_kind_check TO legacy_kind_check`)
		_, err := tx.ExecContext(ctx, migrationSQL(t, migration))
		var pgErr *pq.Error
		if !errors.As(err, &pgErr) || pgErr.Message != "unexpected CHECK constraint legacy_kind_check on mirror.blobs" ||
			!strings.Contains(pgErr.Hint, "rename it to blobs_blob_kind_check") {
			t.Fatalf("expected an actionable error for the legacy check, got %v", err)
		}
	})

	t.Run("installs the check when missing", func(t *testing.T) {
		ctx, tx := beginMigrationTest(t)
		execSQL(t, ctx, tx, migrationSQL(t, "001_mirror.sql"))
		execSQL(t, ctx, tx, `ALTER TABLE mirror.blobs DROP CONSTRAINT blobs_blob_kind_check`)
		execSQL(t, ctx, tx, migrationSQL(t, migration))
		_, err := tx.ExecContext(ctx, `INSERT INTO mirror.blobs
			(blob_kind, hash_algorithm, content_hash, object_key, byte_size, first_seen_at, last_seen_at)
			VALUES ('unknown', 'sha256', repeat('a', 64), 'repo/a', 1, now(), now())`)
		requireConstraintError(t, err, "23514", "blobs_blob_kind_check")
	})
}

func beginMigrationTest(t *testing.T) (context.Context, *sql.Tx) {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a disposable PostgreSQL database")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	t.Cleanup(func() { db.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal("test database connection failed")
	}
	t.Cleanup(func() { tx.Rollback() })
	return ctx, tx
}

func migrationSQL(t *testing.T, name string) string {
	t.Helper()
	data, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return string(data)
}

func execSQL(t *testing.T, ctx context.Context, tx *sql.Tx, statement string) {
	t.Helper()
	if _, err := tx.ExecContext(ctx, statement); err != nil {
		t.Fatal(err)
	}
}

func requireConstraintError(t *testing.T, err error, code, constraint string) {
	t.Helper()
	var pgErr *pq.Error
	if !errors.As(err, &pgErr) || string(pgErr.Code) != code || pgErr.Constraint != constraint {
		t.Fatalf("expected %s from %s, got %v", code, constraint, err)
	}
}
