// Package storage 为 Git Server 装配 PostgreSQL 归档索引及本地或 Kodo 对象后端。
package storage

import (
	"database/sql"

	"github.com/goplus/rescratch/internal/archive/blob"
	"github.com/goplus/rescratch/internal/archive/postgres"
)

type Objects = postgres.Objects
type Snapshots = postgres.Snapshots
type SnapshotRequest = postgres.SnapshotRequest
type ReadIndex = postgres.ReadIndex
type BlobInfo = postgres.BlobInfo

var ErrRepoNotFound = postgres.ErrRepoNotFound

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

func NewReadIndex(db postgres.IndexDB) *ReadIndex { return postgres.NewReadIndex(db) }
