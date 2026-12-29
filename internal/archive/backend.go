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

// ObjectCheckTarget 是存储层物理对象，顺序与批量检查返回的错误列表对应。
type ObjectCheckTarget struct {
	Key  string
	Size int64
}
type BatchChecker interface {
	CheckBatch(context.Context, []ObjectCheckTarget) ([]error, error)
}
