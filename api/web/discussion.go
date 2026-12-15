package web

import "time"

type UserSummary struct {
	UserID     int64  `json:"userId"`
	Username   string `json:"username"`
	AvatarPath string `json:"avatarPath,omitempty"`
}

type UserResponse struct {
	UserSummary
	Bio          *string `json:"bio,omitempty"`
	ProjectCount int64   `json:"projectCount"`
}

type ListAuthorsResponse struct {
	Items      []UserResponse `json:"items"`
	Limit      int            `json:"limit"`
	NextMarker string         `json:"nextMarker,omitempty"`
}

type CommentResponse struct {
	CommentID       int64        `json:"commentId"`
	ParentID        *int64       `json:"parentId,omitempty"`
	Author          UserSummary  `json:"author"`
	ReplyTo         *UserSummary `json:"replyTo,omitempty"`
	Content         string       `json:"content"`
	CreatedAt       time.Time    `json:"createdAt"`
	ReplyCount      *int64       `json:"replyCount,omitempty"`
	IsProjectAuthor bool         `json:"isProjectAuthor"`
}

type ListCommentsResponse struct {
	Items                 []CommentResponse `json:"items"`
	CollectedCommentCount *int64            `json:"collectedCommentCount,omitempty"`
	Limit                 int               `json:"limit"`
	NextMarker            string            `json:"nextMarker,omitempty"`
}
