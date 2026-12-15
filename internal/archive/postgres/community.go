package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	archiveapi "github.com/goplus/rescratch/api/archive"
	"github.com/goplus/rescratch/api/archivebase"
	"github.com/goplus/rescratch/internal/archive"
	"github.com/goplus/rescratch/internal/source/scratch"
)

func (s *Objects) UploadAvatar(ctx context.Context, repo string, data []byte) (int64, error) {
	if !scratch.ValidAvatar(data) {
		return 0, ErrInvalidArgument
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	size := int64(len(data))
	if _, err := s.snapshots.CreateRepository(ctx, repo); err != nil {
		return 0, err
	}
	if _, err := s.upload(ctx, repo, digest, "", size, bytes.NewReader(data), archivebase.BlobKindAvatar); err != nil {
		return 0, err
	}
	return s.VerifiedObjectID(ctx, nil, repo, digest, size, "")
}

func (s *Service) SaveAuthor(ctx context.Context, id int64, a archiveapi.Author) error {
	if id <= 0 || a.UserID <= 0 || strings.TrimSpace(a.Username) == "" {
		return ErrInvalidArgument
	}
	// 先提交身份与简介。对象存储故障不能回滚已获得的公开资料。
	var needsAvatar bool
	err := s.db.QueryRowContext(ctx, `INSERT INTO mirror.users AS u (user_id, username, bio)
 SELECT author_user_id,$3,$4 FROM mirror.projects
 WHERE project_id=$1 AND status='active' AND author_user_id=$2 AND (author_username IS NULL OR author_username=$3)
 ON CONFLICT(user_id) DO UPDATE SET bio=COALESCE(u.bio,excluded.bio), username=excluded.username
 RETURNING avatar_blob_id IS NULL`, id, a.UserID, a.Username, a.Bio).Scan(&needsAvatar)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvalidArgument
	}
	if err != nil || !needsAvatar || len(a.Avatar) == 0 {
		return err
	}
	blobID, err := s.repository.UploadAvatar(ctx, archive.ProjectRepoID(id), a.Avatar)
	if err != nil {
		return err
	}
	_, err = s.db.ExecContext(ctx, `UPDATE mirror.users SET avatar_blob_id=$2 WHERE user_id=$1 AND avatar_blob_id IS NULL`, a.UserID, blobID)
	return err
}

func (s *Service) SaveCommentPage(ctx context.Context, id int64, page archiveapi.CommentPage) (archiveapi.PageResult, error) {
	var result archiveapi.PageResult
	if id <= 0 || page.ParentID < 0 || page.Items == nil || len(page.Items) > 200 {
		return result, ErrInvalidArgument
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1 AND status='active')
 AND ($2::bigint=0 OR EXISTS(SELECT 1 FROM mirror.comments WHERE project_id=$1 AND comment_id=$2 AND parent_id IS NULL))`, id, page.ParentID).Scan(&valid)
	if err != nil {
		return result, err
	}
	if !valid {
		return result, ErrInvalidArgument
	}
	for _, c := range page.Items {
		if c.ParentID != page.ParentID || c.ReplyToUserID < 0 || (c.ParentID == 0 && c.ReplyToUserID != 0) || (c.ParentID != 0 && c.ParentID == c.CommentID) {
			return archiveapi.PageResult{}, ErrInvalidArgument
		}
		if c.CommentID <= 0 || c.UserID <= 0 || c.CreatedAt.IsZero() || strings.TrimSpace(c.Username) == "" || strings.TrimSpace(c.Content) == "" {
			result.Skipped++
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.users (user_id,username) VALUES($1,$2) ON CONFLICT DO NOTHING`, c.UserID, c.Username); err != nil {
			return archiveapi.PageResult{}, err
		}
		row, err := tx.ExecContext(ctx, `INSERT INTO mirror.comments(project_id,comment_id,user_id,parent_id,reply_to_user_id,content,created_at)
 VALUES($1,$2,$3,NULLIF($4::bigint,0),NULLIF($5::bigint,0),$6,$7) ON CONFLICT(project_id,comment_id) DO NOTHING`, id, c.CommentID, c.UserID, c.ParentID, c.ReplyToUserID, c.Content, c.CreatedAt)
		if err != nil {
			return archiveapi.PageResult{}, err
		}
		if n, err := row.RowsAffected(); err != nil {
			return archiveapi.PageResult{}, err
		} else if n == 0 {
			result.Duplicate++
		} else {
			result.Added++
		}
	}
	if err := tx.Commit(); err != nil {
		return archiveapi.PageResult{}, err
	}
	return result, nil
}
