package archive

import (
	"context"
	"io"
	"os"
)

type Backend interface {
	Stage() (*os.File, func(), error)
	Put(ctx context.Context, key, stagedFile string) error
	Open(ctx context.Context, key string, size int64) (io.ReadCloser, error)
	Check(ctx context.Context, key string, size int64) error
	Close() error
}
