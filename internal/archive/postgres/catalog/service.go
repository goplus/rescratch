// Package catalog manages Scratch projects, observations and their published versions.
package catalog

import (
	"context"
	"database/sql"
	"errors"
	"io"

	archiveapi "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/catalog"
	"github.com/goplus/rescratch/api/repository"
	storage "github.com/goplus/rescratch/internal/archive/postgres"
)

// Repository supplies a snapshot of repository data in the Catalog caller's transaction.
// Opening the physical contents of an attachment happens before starting a write transaction.
type Repository interface {
	HeadInTx(context.Context, *sql.Tx, string, bool) (*string, error)
	FilesInTx(context.Context, *sql.Tx, string, string) ([]archiveapi.RepositoryFile, error)
	CommitInTx(context.Context, *sql.Tx, string, string, storage.SnapshotRequest) (storage.Receipt, bool, error)
	VerifiedObjectID(context.Context, *sql.Tx, string, string, int64, string) (int64, error)
	VerifiedObjectsByID(context.Context, *sql.Tx, string, []int64) (map[int64]repository.Object, error)
	OpenObject(context.Context, string, string) (io.ReadCloser, int64, error)
}

type Service struct {
	tx         *sql.Tx // set only on the transaction-scoped publication adapter
	db         *sql.DB
	repository Repository
}

func New(db *sql.DB, repository Repository) *Service {
	return &Service{db: db, repository: repository}
}

func (s *Service) Receipt(ctx context.Context, publisher, key string, id int64) (api.Receipt, error) {
	project, _, receipt, err := publicationReceipt(ctx, s.db, publisher, key)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && project != id) {
		return api.Receipt{}, ErrPublicationNotFound
	}
	return receipt, err
}
