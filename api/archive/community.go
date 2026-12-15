package archive

import (
	"context"
	"encoding/json"
	"net/http"
	"time"
)

type Author struct {
	UserID   int64   `json:"userId"`
	Username string  `json:"username"`
	Bio      *string `json:"bio,omitempty"`
	Avatar   []byte  `json:"avatar,omitempty"`
}

type Comment struct {
	CommentID     int64     `json:"commentId"`
	UserID        int64     `json:"userId"`
	Username      string    `json:"username"`
	ParentID      int64     `json:"parentId,omitempty"`
	ReplyToUserID int64     `json:"replyToUserId,omitempty"`
	Content       string    `json:"content"`
	CreatedAt     time.Time `json:"createdAt"`
}

type CommentPage struct {
	ParentID int64     `json:"parentId,omitempty"`
	Items    []Comment `json:"items"`
}

type PageResult struct {
	Added     int `json:"added"`
	Duplicate int `json:"duplicate"`
	Skipped   int `json:"skipped"`
}

func (r RepositoryClient) SaveAuthor(ctx context.Context, projectID int64, a Author) error {
	body, err := json.Marshal(a)
	if err != nil {
		return err
	}
	return (Client{Repository: r}).call(ctx, http.MethodPut, projectID, "/author", body, &struct{}{})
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
