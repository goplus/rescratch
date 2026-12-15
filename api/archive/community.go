package archive

import (
	"context"
	"encoding/json"
	"fmt"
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
	Items []Comment `json:"items"`
}

type AuthorResult struct {
	MissingAvatar bool `json:"missingAvatar"`
}
type AvatarUpload struct {
	Avatar []byte `json:"avatar"`
}

type PageResult struct {
	MissingAvatarUserIDs []int64 `json:"missingAvatarUserIds,omitempty"`
	Added                int     `json:"added"`
	Duplicate            int     `json:"duplicate"`
	Skipped              int     `json:"skipped"`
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

func (r RepositoryClient) SaveCommenterAvatar(ctx context.Context, projectID, userID int64, data []byte) error {
	body, err := json.Marshal(AvatarUpload{Avatar: data})
	if err != nil {
		return err
	}
	return (Client{Repository: r}).call(ctx, http.MethodPut, projectID, fmt.Sprintf("/commenters/%d/avatar", userID), body, &struct{}{})
}
