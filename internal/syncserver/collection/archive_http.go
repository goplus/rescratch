package collection

import "github.com/goplus/rescratch/api/repository"

type HTTPArchive = repository.RepositoryClient
type Object = repository.Object

var errArchiveUnavailable = repository.ErrUnavailable
