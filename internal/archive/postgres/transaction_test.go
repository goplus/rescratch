package postgres

import (
	"database/sql"
	"errors"
	"slices"
	"strings"
	"testing"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
)

func TestRepositoryTransactionUsesCallerSnapshot(t *testing.T) {
	db := newSnapshotTestDB(t)
	ctx := t.Context()
	snapshots := NewSnapshots(db)
	objects, err := OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = objects.Close() })
	const repo = "test-repo"
	if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	file := registerSnapshotFixture(t, db, repo, "raw.bin")
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback()
	id, err := objects.VerifiedObjectID(ctx, tx, repo, file.SHA256, file.Size, "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := objects.VerifiedObjectID(ctx, tx, repo, file.SHA256, file.Size, strings.Repeat("0", 32)); !errors.Is(err, ErrObjectRequired) {
		t.Fatalf("unregistered MD5: %v", err)
	}
	verified, err := objects.VerifiedObjectsByID(ctx, tx, repo, []int64{id, -1})
	if err != nil || len(verified) != 1 || verified[id] != (archiveapi.Object{SHA256: file.SHA256, Size: file.Size}) {
		t.Fatalf("verified objects = %v, %v", verified, err)
	}
	foreign, err := objects.VerifiedObjectsByID(ctx, tx, "other", []int64{id})
	if err != nil || len(foreign) != 0 {
		t.Fatalf("another repository can see objects: %v, %v", foreign, err)
	}

	request := SnapshotRequest{Mode: archivebase.CommitModeMain, Files: []archiveapi.RepositoryFile{file}}
	receipt, created, err := objects.CommitInTx(ctx, tx, repo, "op1", request)
	if err != nil || !created {
		t.Fatalf("create snapshot: created=%v, err=%v", created, err)
	}
	head, err := objects.HeadInTx(ctx, tx, repo, true)
	if err != nil || head == nil || *head != receipt.CommitID {
		t.Fatalf("head inside transaction: %v, %v", head, err)
	}
	files, err := objects.FilesInTx(ctx, tx, repo, receipt.CommitID)
	if err != nil || !slices.Equal(files, request.Files) {
		t.Fatalf("files inside transaction: %v, %v", files, err)
	}
	if head, err := snapshots.MainHead(ctx, repo); err != nil || head != nil {
		t.Fatalf("head visible outside transaction: %v, %v", head, err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, err := snapshots.ListFiles(ctx, repo, receipt.CommitID); !errors.Is(err, ErrCommitNotFound) {
		t.Fatalf("snapshot survived rollback: %v", err)
	}
	if head, err := snapshots.MainHead(ctx, repo); err != nil || head != nil {
		t.Fatalf("head survived rollback: %v, %v", head, err)
	}

	view, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer view.Rollback()
	if head, err := objects.HeadInTx(ctx, view, repo, false); err != nil || head != nil {
		t.Fatalf("initial head in read view: %v, %v", head, err)
	}
	published, _, err := snapshots.Commit(ctx, repo, "another-op", request)
	if err != nil {
		t.Fatal(err)
	}
	if head, err := objects.HeadInTx(ctx, view, repo, false); err != nil || head != nil {
		t.Fatalf("head changed inside read view: %v, %v", head, err)
	}
	if _, err := objects.FilesInTx(ctx, view, repo, published.CommitID); !errors.Is(err, ErrCommitNotFound) {
		t.Fatalf("new snapshot visible inside old read view: %v", err)
	}
}
