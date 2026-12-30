package collect

import (
	"context"

	archiveapi "github.com/goplus/rescratch/api/archive"
)

type discussionFixture struct {
	saveAuthor func(archiveapi.Author) error
	savePage   func(archiveapi.CommentPage) (archiveapi.PageResult, error)
}

func (f discussionFixture) SaveAuthor(_ context.Context, _ int64, a archiveapi.Author) (archiveapi.AuthorResult, error) {
	return archiveapi.AuthorResult{MissingAvatar: true}, f.saveAuthor(a)
}

func (f discussionFixture) SaveCommentPage(_ context.Context, _ int64, p archiveapi.CommentPage) (archiveapi.PageResult, error) {
	return f.savePage(p)
}
