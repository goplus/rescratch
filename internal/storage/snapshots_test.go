package storage

import (
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/google/uuid"
	_ "github.com/lib/pq"

	"github.com/goplus/rescratch/model"
)

func TestPostgreSQLSnapshots(t *testing.T) {
	db := newSnapshotTestDB(t)
	store := NewSnapshots(db)
	ctx := t.Context()
	const repo = "sample"
	for _, want := range []bool{true, false} {
		created, err := store.CreateRepository(ctx, repo)
		if err != nil || created != want {
			t.Fatalf("CreateRepository: created=%v, want %v, error=%v", created, want, err)
		}
	}
	if head, err := store.MainHead(ctx, repo); err != nil || head != nil {
		t.Fatalf("initial head = %v, %v", head, err)
	}

	oldFile := registerSnapshotFixture(t, db, repo, "nested/a&b.txt")
	newFile := registerSnapshotFixture(t, db, repo, "nested/replacement.txt")
	binary := registerSnapshotFixture(t, db, repo, "raw.bin")
	newFile.Path = oldFile.Path
	firstRequest := SnapshotRequest{Mode: model.CommitModeMain, Files: []model.RepositoryFile{binary, oldFile}}
	first, created, err := store.Commit(ctx, repo, "op1", firstRequest)
	if err != nil || !created || first.Ref == nil || *first.Ref != "refs/heads/main" || first.PreviousCommitID != nil {
		t.Fatalf("first commit: %+v, created=%v, error=%v", first, created, err)
	}

	missing := newFile
	missing.Size++
	secondRequest := SnapshotRequest{Mode: model.CommitModeMain, ParentCommitID: &first.CommitID, Files: []model.RepositoryFile{missing}}
	if _, _, err := store.Commit(ctx, repo, "op2", secondRequest); !errors.Is(err, ErrObjectRequired) {
		t.Fatalf("wrong object size: %v", err)
	}
	secondRequest.Files[0] = newFile
	if _, err := db.ExecContext(ctx, "UPDATE mirror.blobs SET storage_encoding = 'zstd' WHERE content_hash = $1", newFile.SHA256); err != nil {
		t.Fatal(err)
	}
	if _, _, err := store.Commit(ctx, repo, "op2", secondRequest); !errors.Is(err, ErrObjectRequired) {
		t.Fatalf("unreadable encoding: %v", err)
	}
	if head, err := store.MainHead(ctx, repo); err != nil || head == nil || *head != first.CommitID {
		t.Fatalf("unreadable object advanced main: %v, %v", head, err)
	}
	if _, err := db.ExecContext(ctx, "UPDATE mirror.blobs SET storage_encoding = 'identity' WHERE content_hash = $1", newFile.SHA256); err != nil {
		t.Fatal(err)
	}
	second, created, err := store.Commit(ctx, repo, "op2", secondRequest)
	if err != nil || !created || second.PreviousCommitID == nil || *second.PreviousCommitID != first.CommitID {
		t.Fatalf("second commit: %+v, created=%v, error=%v", second, created, err)
	}
	for _, tc := range []struct {
		commitID string
		want     []model.RepositoryFile
	}{
		{first.CommitID, []model.RepositoryFile{oldFile, binary}},
		{second.CommitID, []model.RepositoryFile{newFile}},
	} {
		files, err := store.ListFiles(ctx, repo, tc.commitID)
		if err != nil || !slices.Equal(files, tc.want) {
			t.Fatalf("commit %s files=%v, want %v, error=%v", tc.commitID, files, tc.want, err)
		}
	}
	firstRequest.Files = []model.RepositoryFile{oldFile, binary}
	replay, created, err := store.Commit(ctx, repo, "op1", firstRequest)
	if err != nil || created || replay.CommitID != first.CommitID || replay.TreeDigest != first.TreeDigest ||
		replay.Ref == nil || *replay.Ref != *first.Ref || replay.PreviousCommitID != nil {
		t.Fatalf("replay after main advanced: %+v, created=%v, error=%v", replay, created, err)
	}
	if _, _, err := store.Commit(ctx, repo, "op1", secondRequest); !errors.Is(err, ErrOperationMismatch) {
		t.Fatalf("reusing an operation ID with different input: %v", err)
	}
	_, _, err = store.Commit(ctx, repo, "stale", firstRequest)
	var conflict *RefConflict
	if !errors.As(err, &conflict) || conflict.CurrentHead == nil || *conflict.CurrentHead != second.CommitID {
		t.Fatalf("stale CAS: %+v, error=%v", conflict, err)
	}

	detachedRequest := SnapshotRequest{Mode: model.CommitModeDetached, ParentCommitID: &first.CommitID, Files: firstRequest.Files}
	detached, created, err := store.Commit(ctx, repo, "detached", detachedRequest)
	if err != nil || !created || detached.CommitID == first.CommitID || detached.TreeDigest != first.TreeDigest ||
		detached.Ref != nil || detached.PreviousCommitID != nil {
		t.Fatalf("detached commit: %+v, created=%v, error=%v", detached, created, err)
	}
	if head, err := store.MainHead(ctx, repo); err != nil || head == nil || *head != second.CommitID {
		t.Fatalf("head after detached commit = %v, %v", head, err)
	}
	if _, err := store.CreateRepository(ctx, "other"); err != nil {
		t.Fatal(err)
	}
	if _, err := store.ListFiles(ctx, "other", first.CommitID); !errors.Is(err, ErrCommitNotFound) {
		t.Fatalf("cross-repo read: %v", err)
	}
	if _, _, err := store.Commit(ctx, "other", "foreign-parent", detachedRequest); !errors.Is(err, ErrCommitNotFound) {
		t.Fatalf("cross-repo parent: %v", err)
	}
	if _, _, err := store.Commit(ctx, "other", "foreign-object", firstRequest); !errors.Is(err, ErrObjectRequired) {
		t.Fatalf("cross-repo object: %v", err)
	}

	concurrentRequest := SnapshotRequest{Mode: model.CommitModeMain, ParentCommitID: &second.CommitID, Files: []model.RepositoryFile{}}
	results := make(chan error, 2)
	var workers sync.WaitGroup
	for _, operation := range []string{"concurrent-1", "concurrent-2"} {
		workers.Go(func() {
			_, _, err := store.Commit(ctx, repo, operation, concurrentRequest)
			results <- err
		})
	}
	workers.Wait()
	close(results)
	var succeeded, rejected int
	for err := range results {
		var conflict *RefConflict
		switch {
		case err == nil:
			succeeded++
		case errors.As(err, &conflict):
			rejected++
		default:
			t.Fatal(err)
		}
	}
	var count int
	if err := db.QueryRowContext(ctx, `SELECT count(*) FROM mirror.repository_commits WHERE repo_id = $1`, repo).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if succeeded != 1 || rejected != 1 || count != 4 {
		t.Fatalf("competing writers: %d succeeded, %d rejected, %d commits total", succeeded, rejected, count)
	}
}

func registerSnapshotFixture(t *testing.T, db *sql.DB, repo, path string) model.RepositoryFile {
	t.Helper()
	raw, err := os.ReadFile(filepath.Join("../../testdata/m1/storage", path))
	if err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(raw))
	_, err = db.ExecContext(t.Context(), `
WITH inserted AS (
    INSERT INTO mirror.blobs (blob_kind, hash_algorithm, content_hash, object_key, byte_size, first_seen_at, last_seen_at)
    VALUES ('repository', 'sha256', $1, 'repository/' || $1, $2, now(), now()) RETURNING blob_id
)
INSERT INTO mirror.repository_objects (repo_id, sha256, blob_id)
SELECT $3, $1, blob_id FROM inserted`, digest, len(raw), repo)
	if err != nil {
		t.Fatal(err)
	}
	return model.RepositoryFile{Path: path, SHA256: digest, Size: int64(len(raw))}
}

func newSnapshotTestDB(t *testing.T) *sql.DB {
	t.Helper()
	dsn := os.Getenv("TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("set TEST_DATABASE_URL to a disposable PostgreSQL cluster with CREATEDB permission")
	}
	base, err := url.Parse(dsn)
	if err != nil || (base.Scheme != "postgres" && base.Scheme != "postgresql") {
		t.Fatal("TEST_DATABASE_URL must be a PostgreSQL URL")
	}
	admin, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal("invalid test database configuration")
	}
	t.Cleanup(func() { _ = admin.Close() })
	name := "rescratch_storage_" + strings.ReplaceAll(uuid.NewString(), "-", "")
	if _, err := admin.ExecContext(t.Context(), "CREATE DATABASE "+name); err != nil {
		t.Fatal("could not create isolated storage test database")
	}
	t.Cleanup(func() {
		if _, err := admin.Exec("DROP DATABASE " + name); err != nil {
			t.Errorf("drop storage test database: %v", err)
		}
	})
	base.Path = "/" + name
	params := base.Query()
	params.Del("dbname")
	base.RawQuery = params.Encode()
	db, err := sql.Open("postgres", base.String())
	if err != nil {
		t.Fatal("invalid isolated database configuration")
	}
	t.Cleanup(func() { _ = db.Close() })
	migrations, err := filepath.Glob("../../migrations/*.sql")
	if err != nil || len(migrations) == 0 {
		t.Fatalf("find PostgreSQL migrations: %v", err)
	}
	for _, path := range migrations {
		raw, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.ExecContext(t.Context(), string(raw)); err != nil {
			t.Fatalf("apply %s: %v", path, err)
		}
	}
	return db
}
