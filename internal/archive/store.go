package archive

import (
	"context"
	"encoding/json"
	"io"
	"time"
)

type RepoID = string
type ObservationID = int64

type LockMode bool

const (
	ReadHead LockMode = false
	// LockHead requires a transaction-scoped store and holds the repository lock until it ends.
	LockHead LockMode = true
)

type Commit struct{ CommitID CommitID }
type ObjectRef struct {
	SHA256, MD5 string
	Size        int64
}

type SnapshotStore interface {
	Head(context.Context, RepoID, LockMode) (CommitID, error)
	Files(context.Context, RepoID, CommitID) ([]File, error)
	Apply(context.Context, RepoID, Decision, Trees) (Commit, error)
}

type ObjectStore interface {
	Put(context.Context, RepoID, ObjectRef, io.Reader) error
	Open(context.Context, RepoID, ObjectRef) (io.ReadCloser, error)
	Verify(context.Context, RepoID, ObjectRef) (bool, error)
}

type PublicationKey struct{ Publisher, ID string }

// Body carries the canonical request whose digest is persisted with the receipt.
type Publication struct {
	Key       PublicationKey
	ProjectID int64
	Digest    string
	Body      json.RawMessage
}

type Receipt json.RawMessage
type PublicationRecord struct {
	Key           PublicationKey
	ProjectID     int64
	Digest        string
	Receipt       Receipt
	SourceRunID   *[16]byte
	SourceTaskID  string
	ObservationID *ObservationID
	PublishedAt   time.Time
}

type CatalogStore interface {
	Project(context.Context, int64) (Project, error)
	Observe(context.Context, Observation) (ObservationID, error)
	Lookup(context.Context, PublicationKey) (PublicationRecord, bool, error)
	Execute(context.Context, Publication) (Receipt, bool, error)
	RecordPublication(context.Context, PublicationRecord) error
}

// ApplyDecision writes both trees against the head seen before the optional revert.
func ApplyDecision(d Decision, write func(CommitMode, Tree) (CommitID, error)) (CommitID, error) {
	if d.RevertMain != nil {
		if _, err := write(Main, *d.RevertMain); err != nil {
			return "", err
		}
	}
	if d.NewCommit != nil {
		return write(d.Mode, *d.NewCommit)
	}
	return d.CommitID, nil
}
