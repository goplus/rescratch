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

func TestStorageAndSyncUpgradePreservesLegacyData(t *testing.T) {
	ctx, tx := beginMigrationTest(t)
	execSQL(t, ctx, tx, migrationSQL(t, "001_mirror.sql"))
	execSQL(t, ctx, tx, `
INSERT INTO mirror.projects (project_id, title, current_version_id, status_since, first_seen_at, last_observed_at)
VALUES (100, 'Legacy project', repeat('a', 64), now(), now(), now());
INSERT INTO mirror.collection_runs (run_id, config_path, config_sha256, configured_project_count, status, started_at, requested_rps, worker_count)
VALUES (md5('legacy run')::uuid, 'fixture', repeat('b', 64), 1, 'succeeded', now(), 1, 1);
INSERT INTO mirror.blobs (blob_kind, hash_algorithm, content_hash, object_key, byte_size, first_seen_at, last_seen_at)
VALUES ('project', 'sha256', repeat('a', 64), 'legacy/project', 10, now(), now()),
       ('asset', 'md5', md5('asset'), 'legacy/asset', 5, now(), now());
INSERT INTO mirror.project_versions (project_id, version_id, format, byte_size, project_blob_id, first_seen_at, asset_count, complete)
VALUES (100, repeat('a', 64), 'scratch3_json', 10, 1, now(), 1, true);
INSERT INTO mirror.observations (run_id, project_id, version_id, observed_at, result, project_blob_id)
VALUES (md5('legacy run')::uuid, 100, repeat('a', 64), now(), 'ok', 1);
INSERT INTO mirror.assets (md5ext, asset_id, data_format, blob_id, first_seen_at, last_seen_at)
VALUES (md5('asset') || '.svg', md5('asset'), 'svg', 2, now(), now());
INSERT INTO mirror.project_version_assets (project_id, version_id, md5ext, status, first_seen_at)
VALUES (100, repeat('a', 64), md5('asset') || '.svg', 'ok', now());
SET CONSTRAINTS ALL IMMEDIATE;
`)
	execSQL(t, ctx, tx, migrationSQL(t, "002_storage.sql"))
	execSQL(t, ctx, tx, migrationSQL(t, "003_sync.sql"))

	var count int
	err := tx.QueryRowContext(ctx, `
SELECT count(*)
FROM mirror.projects p
JOIN mirror.project_versions v ON (v.project_id, v.version_id) = (p.project_id, p.current_version_id)
JOIN mirror.observations o ON (o.project_id, o.version_id) = (v.project_id, v.version_id)
JOIN mirror.project_version_assets va ON (va.project_id, va.version_id) = (v.project_id, v.version_id)
JOIN mirror.assets a USING (md5ext)
JOIN mirror.blobs project_blob ON project_blob.blob_id = v.project_blob_id
JOIN mirror.blobs asset_blob ON asset_blob.blob_id = a.blob_id
WHERE p.project_id = 100 AND p.title = 'Legacy project' AND v.version_id = repeat('a', 64)
    AND o.run_id = md5('legacy run')::uuid AND o.result = 'ok' AND o.project_blob_id = v.project_blob_id
    AND a.md5ext = md5('asset') || '.svg'
    AND project_blob.object_key = 'legacy/project' AND asset_blob.object_key = 'legacy/asset'
    AND p.repo_id IS NULL AND v.repo_id IS NULL AND v.commit_id IS NULL
    AND o.repo_id IS NULL AND o.commit_id IS NULL AND a.content_sha256 IS NULL
`).Scan(&count)
	if err != nil || count != 1 {
		t.Fatalf("expected the legacy project, version, observation and asset links with unmapped rows, got %d (%v)", count, err)
	}

	execSQL(t, ctx, tx, `
INSERT INTO mirror.blobs (blob_kind, hash_algorithm, content_hash, object_key, byte_size, first_seen_at, last_seen_at)
VALUES ('repository', 'sha256', repeat('c', 64), 'repo/file', 1, now(), now());
INSERT INTO mirror.repositories (repo_id) VALUES ('repo-a'), ('repo-b');
INSERT INTO mirror.repository_commits (repo_id, commit_id, operation_id, mode, tree_digest, files)
VALUES ('repo-a', 'root-a', 'publish', 'detached', repeat('c', 64), '[]'),
       ('repo-b', 'root-b', 'publish', 'detached', repeat('c', 64), '[]');
`)
	for _, tc := range []struct {
		name, operation, parent, code, constraint string
	}{
		{"cross-repository parent", "another-publish", "root-b", "23503", "repository_commits_repo_id_parent_commit_id_fkey"},
		{"duplicate operation ID", "publish", "root-a", "23505", "repository_commits_repo_id_operation_id_key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			execSQL(t, ctx, tx, "SAVEPOINT invalid_commit")
			_, err := tx.ExecContext(ctx, `
INSERT INTO mirror.repository_commits (repo_id, commit_id, operation_id, mode, parent_commit_id, tree_digest, files)
VALUES ('repo-a', 'child', $1, 'detached', $2, repeat('c', 64), '[]')
`, tc.operation, tc.parent)
			execSQL(t, ctx, tx, "ROLLBACK TO SAVEPOINT invalid_commit")
			requireConstraintError(t, err, tc.code, tc.constraint)
		})
	}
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
