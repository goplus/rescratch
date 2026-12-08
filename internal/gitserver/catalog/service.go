package catalog

import (
	"database/sql"

	adapter "github.com/goplus/rescratch/internal/archive/postgres/catalog"
)

type Service = adapter.Service
type Repository = adapter.Repository

const RepoPrefix = adapter.RepoPrefix

func RepoID(id int64) string                   { return adapter.RepoID(id) }
func New(db *sql.DB, repo Repository) *Service { return adapter.New(db, repo) }

var ErrPublicationMismatch = adapter.ErrPublicationMismatch
var ErrPublicationNotFound = adapter.ErrPublicationNotFound
