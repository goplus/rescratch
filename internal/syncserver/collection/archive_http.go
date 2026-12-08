package collection

import (
	archiveapi "github.com/goplus/rescratch/api/archive"
)

type HTTPArchive = archiveapi.RepositoryClient
type Object = archiveapi.Object

var errArchiveUnavailable = archiveapi.ErrUnavailable
