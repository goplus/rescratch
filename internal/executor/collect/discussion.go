package collect

import (
	"context"

	archiveapi "github.com/goplus/rescratch/api/archive"
)

type discussionArchive interface {
	SaveAuthor(context.Context, int64, archiveapi.Author) (archiveapi.AuthorResult, error)
	SaveCommentPage(context.Context, int64, archiveapi.CommentPage) (archiveapi.PageResult, error)
}

var _ discussionArchive = archiveapi.RepositoryClient{}
