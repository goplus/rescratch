package postgres

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"io"

	"github.com/google/uuid"

	"github.com/goplus/rescratch/internal/archive"
)

var _ archive.SnapshotStore = (*Snapshots)(nil)
var _ archive.ObjectStore = (*Objects)(nil)

func (s *Snapshots) Head(ctx context.Context, repo string, lock archive.LockMode) (string, error) {
	if lock == archive.LockHead {
		return "", fmt.Errorf("%w: LockHead requires a snapshot transaction", archive.ErrInvalidArgument)
	}
	return snapshotHead(ctx, s.db, repo, lock)
}
func snapshotHead(ctx context.Context, reader rowReader, repo string, lock archive.LockMode) (string, error) {
	head, err := readHead(ctx, reader, repo, bool(lock))
	if head == nil {
		return "", err
	}
	return *head, err
}

func (s *Snapshots) Files(ctx context.Context, repo, commit string) ([]archive.File, error) {
	return s.ListFiles(ctx, repo, commit)
}

func (s *Snapshots) Apply(ctx context.Context, repo string, d archive.Decision, trees archive.Trees) (archive.Commit, error) {
	var commit archive.Commit
	err := s.WithTransaction(ctx, func(store archive.SnapshotStore) error {
		var err error
		commit, err = store.Apply(ctx, repo, d, trees)
		return err
	})
	if err != nil {
		return archive.Commit{}, err
	}
	return commit, nil
}

// WithTransaction keeps LockHead and subsequent snapshot operations on one connection.
// A failed snapshot write rolls back the transaction even if fn handles its error.
func (s *Snapshots) WithTransaction(ctx context.Context, fn func(archive.SnapshotStore) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return err
	}
	defer tx.Rollback()
	if err = fn(snapshotTransaction{tx}); err != nil {
		return err
	}
	return tx.Commit()
}

type snapshotTransaction struct{ tx *sql.Tx }

func (s snapshotTransaction) Head(ctx context.Context, repo string, lock archive.LockMode) (string, error) {
	return snapshotHead(ctx, s.tx, repo, lock)
}
func (s snapshotTransaction) Files(ctx context.Context, repo, commit string) ([]archive.File, error) {
	return listFiles(ctx, s.tx, repo, commit)
}
func (s snapshotTransaction) Apply(ctx context.Context, repo string, d archive.Decision, trees archive.Trees) (archive.Commit, error) {
	tx := s.tx
	var parent *string
	if trees.Current != nil {
		parent = &trees.Current.CommitID
	}
	// Recheck the observed head under the same lock as both writes.
	actual, err := readHead(ctx, tx, repo, true)
	if err != nil {
		return archive.Commit{}, err
	}
	if err := archive.CheckHead(trees.Snapshot.Kind, trees.Snapshot.ExpectedHead, actual); err != nil {
		return archive.Commit{}, err
	}
	id, err := archive.ApplyDecision(d, func(mode archive.CommitMode, tree archive.Tree) (string, error) {
		r, _, err := commitInTransaction(ctx, tx, repo, "catalog:"+uuid.NewString(), SnapshotRequest{Mode: mode, ParentCommitID: parent, Files: tree.Files})
		return r.CommitID, err
	})
	if err != nil {
		// A business error on the second write leaves PostgreSQL able to commit the first.
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			return archive.Commit{}, errors.Join(err, rollbackErr)
		}
		return archive.Commit{}, err
	}
	return archive.Commit{CommitID: id}, nil
}

func (s *Objects) Put(ctx context.Context, repo string, ref archive.ObjectRef, r io.Reader) error {
	_, err := s.Upload(ctx, repo, ref.SHA256, ref.MD5, ref.Size, r)
	return err
}

func (s *Objects) Open(ctx context.Context, repo string, ref archive.ObjectRef) (io.ReadCloser, error) {
	r, size, err := s.OpenObject(ctx, repo, ref.SHA256)
	if err != nil {
		return nil, err
	}
	if size != ref.Size {
		r.Close()
		return nil, archive.ErrHashMismatch
	}
	return r, nil
}

func (s *Objects) Verify(ctx context.Context, repo string, ref archive.ObjectRef) (bool, error) {
	r, err := s.Open(ctx, repo, ref)
	if errors.Is(err, archive.ErrObjectAbsent) || errors.Is(err, archive.ErrObjectUnverified) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer r.Close()
	sha := sha256.New()
	var writer io.Writer = sha
	md := md5.New()
	if ref.MD5 != "" {
		writer = io.MultiWriter(sha, md)
	}
	n, err := io.Copy(writer, r)
	if err != nil {
		return false, err
	}
	if n != ref.Size || hex.EncodeToString(sha.Sum(nil)) != ref.SHA256 || (ref.MD5 != "" && hex.EncodeToString(md.Sum(nil)) != ref.MD5) {
		return false, archive.ErrHashMismatch
	}
	return true, nil
}
