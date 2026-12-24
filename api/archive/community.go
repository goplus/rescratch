package archive

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

type Author struct {
	UserID   int64  `json:"userId"`
	Username string `json:"username"`
	Avatar   []byte `json:"avatar,omitempty"`
}

type Comment struct {
	CommentID int64     `json:"commentId"`
	UserID    int64     `json:"userId"`
	Username  string    `json:"username"`
	Content   string    `json:"content"`
	CreatedAt time.Time `json:"createdAt"`
}

type CommentPage struct {
	OperationID string    `json:"operationId,omitempty"` // 同一个分页任务重投时取回首次保存计数
	Items       []Comment `json:"items"`
}

type AuthorResult struct {
	MissingAvatar bool `json:"missingAvatar"`
}
type PageResult struct {
	Added     int `json:"added"`
	Duplicate int `json:"duplicate"`
	Skipped   int `json:"skipped"`
}

func (r RepositoryClient) SaveAuthor(ctx context.Context, projectID int64, a Author) (AuthorResult, error) {
	var result AuthorResult
	body, err := json.Marshal(a)
	if err != nil {
		return result, err
	}
	err = (Client{Repository: r}).call(ctx, http.MethodPut, projectID, "/author", body, &result)
	return result, err
}

func (r RepositoryClient) SaveCommentPage(ctx context.Context, projectID int64, page CommentPage) (PageResult, error) {
	var result PageResult
	body, err := json.Marshal(page)
	if err != nil {
		return result, err
	}
	err = (Client{Repository: r}).call(ctx, http.MethodPost, projectID, "/comments", body, &result)
	return result, err
}
