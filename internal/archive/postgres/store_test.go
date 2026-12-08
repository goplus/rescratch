package postgres

import (
	"bytes"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"io"
	"testing"

	"github.com/lib/pq"

	"github.com/goplus/rescratch/internal/archive"
)

func TestStoreAppliesBothWritesAtomically(t *testing.T) {
	ctx := t.Context()
	snapshots := NewSnapshots(newSnapshotTestDB(t))
	objects, err := OpenLocalObjects(snapshots, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer objects.Close()
	const repo = "ports"
	if _, err := snapshots.CreateRepository(ctx, repo); err != nil {
		t.Fatal(err)
	}
	data := []byte("original")
	ref := archive.ObjectRef{SHA256: fmt.Sprintf("%x", sha256.Sum256(data)), Size: int64(len(data))}
	if found, err := objects.Verify(ctx, repo, ref); err != nil || found {
		t.Fatal(found, err)
	}
	if err = objects.Put(ctx, repo, ref, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
	if found, err := objects.Verify(ctx, repo, ref); err != nil || !found {
		t.Fatal(found, err)
	}
	body, err := objects.Open(ctx, repo, ref)
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(body)
	body.Close()
	if err != nil || !bytes.Equal(got, data) {
		t.Fatal(got, err)
	}
	tree := archive.Tree{Files: []archive.File{{Path: "file", SHA256: ref.SHA256, Size: ref.Size}}}
	first, err := snapshots.Apply(ctx, repo, archive.Decision{NewCommit: &tree, Mode: archive.Main}, archive.Trees{Snapshot: archive.Tree{Kind: "replace"}})
	if err != nil {
		t.Fatal(err)
	}
	tree.CommitID = first.CommitID
	trees := archive.Trees{Snapshot: archive.Tree{Kind: "replace", ExpectedHead: &first.CommitID}, Current: &tree}
	bad := archive.Tree{Files: []archive.File{{Path: "another", Size: 1, SHA256: fmt.Sprintf("%x", sha256.Sum256([]byte("absent")))}}}
	_, err = snapshots.Apply(ctx, repo, archive.Decision{RevertMain: &tree, NewCommit: &bad, Mode: archive.Detached}, trees)
	if !errors.Is(err, archive.ErrObjectRequired) {
		t.Fatal(err)
	}
	if head, err := snapshots.Head(ctx, repo, archive.ReadHead); err != nil || head != first.CommitID {
		t.Fatal(head, err)
	}
	t.Run("callback handles missing object", func(t *testing.T) {
		err := snapshots.WithTransaction(ctx, func(store archive.SnapshotStore) error {
			_, err := store.Apply(ctx, repo, archive.Decision{RevertMain: &tree, NewCommit: &bad, Mode: archive.Detached}, trees)
			if !errors.Is(err, archive.ErrObjectRequired) {
				t.Fatalf("Apply returned %v, want ErrObjectRequired", err)
			}
			return nil
		})
		if !errors.Is(err, sql.ErrTxDone) {
			t.Errorf("WithTransaction returned %v, want ErrTxDone", err)
		}
		if head, err := snapshots.Head(ctx, repo, archive.ReadHead); err != nil || head != first.CommitID {
			t.Fatalf("head = %q, want %q, error = %v", head, first.CommitID, err)
		}
		var commits int
		if err := snapshots.db.QueryRowContext(ctx, "SELECT count(*) FROM mirror.repository_commits WHERE repo_id=$1", repo).Scan(&commits); err != nil || commits != 1 {
			t.Fatalf("commits = %d, want 1, error = %v", commits, err)
		}
	})
	detached, err := snapshots.Apply(ctx, repo, archive.Decision{RevertMain: &tree, NewCommit: &tree, Mode: archive.Detached}, trees)
	if err != nil {
		t.Fatal(err)
	}
	head, err := snapshots.Head(ctx, repo, archive.ReadHead)
	if err != nil || head == first.CommitID || head == detached.CommitID {
		t.Fatal(head, detached, err)
	}
	files, err := snapshots.Files(ctx, repo, detached.CommitID)
	if err != nil || len(files) != 1 || files[0] != tree.Files[0] {
		t.Fatal(files, err)
	}
	_, err = snapshots.Apply(ctx, repo, archive.Decision{CommitID: first.CommitID}, trees)
	if !errors.Is(err, archive.ErrStaleHead) {
		t.Fatal(err)
	}
	// A replace must check ExpectedHead even when Current matches the locked head.
	trees.Current = &archive.Tree{CommitID: head}
	_, err = snapshots.Apply(ctx, repo, archive.Decision{CommitID: first.CommitID}, trees)
	if !errors.Is(err, archive.ErrStaleHead) {
		t.Fatalf("replace ignored expected head: %v", err)
	}
	trees.Current = &tree
	trees.Snapshot = archive.Tree{Kind: "reuse", CommitID: first.CommitID}
	reused, err := snapshots.Apply(ctx, repo, archive.Decision{CommitID: first.CommitID}, trees)
	if err != nil || reused.CommitID != first.CommitID {
		t.Fatalf("reuse after head moved: %+v, %v", reused, err)
	}
}

func TestHeadLocksUntilTransactionEnds(t *testing.T) {
	db := newSnapshotTestDB(t)
	ctx := t.Context()
	snapshots := NewSnapshots(db)
	if _, err := snapshots.CreateRepository(ctx, "locked"); err != nil {
		t.Fatal(err)
	}
	if _, err := snapshots.Head(ctx, "locked", archive.LockHead); !errors.Is(err, archive.ErrInvalidArgument) {
		t.Fatalf("unscoped LockHead: %v", err)
	}

	other, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	const probe = "SELECT repo_id FROM mirror.repositories WHERE repo_id=$1 FOR UPDATE NOWAIT"
	tryLock := func() error {
		var id string
		return other.QueryRowContext(ctx, probe, "locked").Scan(&id)
	}
	for _, tc := range []struct {
		name   string
		finish error
	}{{"commit", nil}, {"rollback", errors.New("rollback")}} {
		t.Run(tc.name, func(t *testing.T) {
			err := snapshots.WithTransaction(ctx, func(store archive.SnapshotStore) error {
				if _, err := store.Head(ctx, "locked", archive.LockHead); err != nil {
					return err
				}
				var conflict *pq.Error
				if err := tryLock(); !errors.As(err, &conflict) || conflict.Code != "55P03" {
					t.Fatalf("second connection should be locked, got %v", err)
				}
				return tc.finish
			})
			if !errors.Is(err, tc.finish) {
				t.Fatal(err)
			}
			if err := tryLock(); err != nil {
				t.Fatalf("lock still held after %s: %v", tc.name, err)
			}
		})
	}
}
