package postgres

import (
	"context"
	"crypto/md5"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"io"

	"github.com/google/uuid"
	wire "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive"
)

var _ archive.SnapshotStore = (*Snapshots)(nil)
var _ archive.ObjectStore = (*Objects)(nil)

func (s *Snapshots) Head(ctx context.Context, repo string, lock archive.LockMode) (string, error) {
	head, err := readHead(ctx, s.db, repo, bool(lock))
	if head == nil {
		return "", err
	}
	return *head, err
}

func (s *Snapshots) Files(ctx context.Context, repo, commit string) ([]archive.File, error) {
	files, err := s.ListFiles(ctx, repo, commit)
	if err != nil {
		return nil, err
	}
	return DomainFiles(files), nil
}

func DomainFiles(files []wire.RepositoryFile) []archive.File {
	out := make([]archive.File, len(files))
	for i, file := range files {
		out[i] = archive.File(file)
	}
	return out
}

func WireFiles(files []archive.File) []wire.RepositoryFile {
	out := make([]wire.RepositoryFile, len(files))
	for i, file := range files {
		out[i] = wire.RepositoryFile(file)
	}
	return out
}

func (s *Snapshots) Apply(ctx context.Context, repo string, d archive.Decision, current archive.Tree) (archive.Commit, error) {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelReadCommitted})
	if err != nil {
		return archive.Commit{}, err
	}
	defer tx.Rollback()
	var parent *string
	if current.CommitID != "" {
		parent = &current.CommitID
	}
	// Recheck the observed head under the same lock as both writes.
	actual, err := readHead(ctx, tx, repo, true)
	if err != nil {
		return archive.Commit{}, err
	}
	if err := archive.CheckHead("replace", parent, actual); err != nil {
		return archive.Commit{}, err
	}
	id, err := archive.ApplyDecision(d, func(mode archive.CommitMode, tree archive.Tree) (string, error) {
		r, _, err := commitInTransaction(ctx, tx, repo, "catalog:"+uuid.NewString(), SnapshotRequest{Mode: wire.CommitMode(mode), ParentCommitID: parent, Files: WireFiles(tree.Files)})
		return r.CommitID, err
	})
	if err != nil {
		return archive.Commit{}, err
	}
	if err = tx.Commit(); err != nil {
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
