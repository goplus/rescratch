package archive

import (
	"context"

	"github.com/goplus/rescratch/api/archivebase"
)

type SnapshotRequest struct {
	Mode    archivebase.CommitMode
	Message *string
	// main 模式下表示调用方期望的当前头，detached 模式下表示可选的父提交。
	ParentCommitID *string
	Files          []File
}

type RepositorySnapshots interface {
	CreateRepository(context.Context, string) (bool, error)
	MainHead(context.Context, string) (*string, error)
	Commit(context.Context, string, string, SnapshotRequest) (CommitReceipt, bool, error)
	ListFiles(context.Context, string, string) ([]File, error)
}
