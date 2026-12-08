package collection

import (
	repository "github.com/goplus/rescratch/api/archive"
	archiveclient "github.com/goplus/rescratch/api/archive/client"
)

type HTTPArchive = archiveclient.RepositoryClient
type Object = repository.Object

var errArchiveUnavailable = archiveclient.ErrUnavailable
