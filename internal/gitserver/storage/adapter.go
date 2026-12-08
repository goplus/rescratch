package storage

// TODO(P2): HTTP 装配迁移到 archive 适配器后，删除这个转发入口。

import (
	"database/sql"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/internal/archive/blob"
	"github.com/goplus/rescratch/internal/archive/postgres"
)

type Objects = postgres.Objects
type Snapshots = postgres.Snapshots
type SnapshotRequest = postgres.SnapshotRequest
type RefConflict = postgres.RefConflict
type Receipt = postgres.Receipt
type ObjectQuery = postgres.ObjectQuery
type AvailableObject = postgres.AvailableObject
type ObjectCheck = postgres.ObjectCheck
type ReadIndex = postgres.ReadIndex
type BlobInfo = postgres.BlobInfo

var ErrInvalidArgument = postgres.ErrInvalidArgument
var ErrRepoNotFound = postgres.ErrRepoNotFound
var ErrCommitNotFound = postgres.ErrCommitNotFound
var ErrObjectRequired = postgres.ErrObjectRequired
var ErrOperationMismatch = postgres.ErrOperationMismatch
var ErrObjectNotFound = postgres.ErrObjectNotFound
var ErrFileNotFound = postgres.ErrFileNotFound
var ErrHashMismatch = postgres.ErrHashMismatch
var ErrUnavailable = postgres.ErrUnavailable
var ErrObjectUnverified = postgres.ErrObjectUnverified

type KodoConfig = blob.KodoConfig

func NewSnapshots(db *sql.DB) *Snapshots { return postgres.NewSnapshots(db) }
func OpenLocalObjects(s *Snapshots, dir string) (*Objects, error) {
	b, err := blob.OpenLocal(dir)
	if err != nil {
		return nil, err
	}
	return postgres.NewObjects(s, b), nil
}

func OpenKodoObjects(s *Snapshots, cfg KodoConfig, ak, sk string) (*Objects, error) {
	b, err := blob.OpenKodo(cfg, ak, sk)
	if err != nil {
		return nil, err
	}
	return postgres.NewObjects(s, b), nil
}

func NewReadIndex(db postgres.IndexDB) *ReadIndex          { return postgres.NewReadIndex(db) }
func ValidIdentifier(id string) bool                       { return postgres.ValidIdentifier(id) }
func ValidateManifest(f []archiveapi.RepositoryFile) error { return postgres.ValidateManifest(f) }
