package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"errors"
	"fmt"
	"strings"

	"github.com/lib/pq"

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

var missingAvatar = fmt.Sprintf(`NOT EXISTS (SELECT 1 FROM mirror.blobs b JOIN mirror.repository_objects r USING(blob_id)
 WHERE b.blob_id=u.avatar_blob_id AND b.blob_kind IN ('avatar','repository') AND b.verification_status='verified'
 AND b.byte_size BETWEEN 1 AND %d)`, scratch.MaxAvatarBytes)

func (s *Service) SaveAuthor(ctx context.Context, id int64, a archiveapi.Author) (archiveapi.AuthorResult, error) {
	var result archiveapi.AuthorResult
	if id <= 0 || a.UserID <= 0 || strings.TrimSpace(a.Username) == "" {
		return result, ErrInvalidArgument
	}
	// 先提交身份，头像对象写入失败不回滚用户。
	err := s.db.QueryRowContext(ctx, `INSERT INTO mirror.users AS u (user_id,username)
 SELECT author_user_id,$3 FROM mirror.projects WHERE project_id=$1 AND status='active' AND author_user_id=$2 AND (author_username IS NULL OR author_username=$3)
 ON CONFLICT(user_id) DO UPDATE SET username=excluded.username RETURNING `+missingAvatar, id, a.UserID, a.Username).Scan(&result.MissingAvatar)
	if errors.Is(err, sql.ErrNoRows) {
		return result, ErrInvalidArgument
	}
	if err == nil && result.MissingAvatar && len(a.Avatar) > 0 {
		err = s.saveAvatar(ctx, id, a.UserID, a.Avatar)
		result.MissingAvatar = err != nil
	}
	return result, err
}

func (s *Service) SaveCommenterAvatar(ctx context.Context, id, uid int64, data []byte) error {
	var missing bool
	err := s.db.QueryRowContext(ctx, `SELECT `+missingAvatar+` FROM mirror.users u WHERE user_id=$2 AND EXISTS (
 SELECT 1 FROM mirror.root_comments c JOIN mirror.projects p USING(project_id) WHERE c.project_id=$1 AND c.user_id=$2 AND p.status='active')`, id, uid).Scan(&missing)
	if errors.Is(err, sql.ErrNoRows) {
		return ErrInvalidArgument
	}
	if err != nil || !missing {
		return err
	}
	return s.saveAvatar(ctx, id, uid, data)
}

func (s *Service) saveAvatar(ctx context.Context, id, uid int64, data []byte) error {
	blobID, err := s.repository.UploadAvatar(ctx, archive.ProjectRepoID(id), data)
	if err != nil {
		return err
	}
	// 上传期间其他作品可能已补齐同一用户的头像。
	_, err = s.db.ExecContext(ctx, `UPDATE mirror.users u SET avatar_blob_id=$2 WHERE user_id=$1 AND `+missingAvatar, uid, blobID)
	return err
}

func (s *Service) SaveCommentPage(ctx context.Context, id int64, page archiveapi.CommentPage) (archiveapi.PageResult, error) {
	var result archiveapi.PageResult
	if id <= 0 || page.Items == nil || len(page.Items) > 40 {
		return result, ErrInvalidArgument
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return result, err
	}
	defer tx.Rollback()
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1 AND status='active')`, id).Scan(&valid)
	if err != nil {
		return result, err
	}
	if !valid {
		return result, ErrInvalidArgument
	}
	var ids []int64
	for _, c := range page.Items {
		if c.CommentID <= 0 || c.UserID <= 0 || c.CreatedAt.IsZero() || strings.TrimSpace(c.Username) == "" || strings.TrimSpace(c.Content) == "" {
			result.Skipped++
			continue
		}
		if _, err := tx.ExecContext(ctx, `INSERT INTO mirror.users (user_id,username) VALUES($1,$2) ON CONFLICT DO NOTHING`, c.UserID, c.Username); err != nil {
			return archiveapi.PageResult{}, err
		}
		ids = append(ids, c.CommentID)
		row, err := tx.ExecContext(ctx, `INSERT INTO mirror.comments(project_id,comment_id,user_id,content,created_at)
 VALUES($1,$2,$3,$4,$5) ON CONFLICT(project_id,comment_id) DO NOTHING`, id, c.CommentID, c.UserID, c.Content, c.CreatedAt)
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
	// 重复评论也检查已归档的发言人，复扫时可补齐此前缺失的头像。
	err = tx.QueryRowContext(ctx, `SELECT ARRAY(SELECT DISTINCT u.user_id FROM mirror.root_comments c JOIN mirror.users u USING(user_id)
 WHERE c.project_id=$1 AND c.comment_id=ANY($2) AND `+missingAvatar+` ORDER BY u.user_id)`, id, pq.Array(ids)).Scan(pq.Array(&result.MissingAvatarUserIDs))
	if err != nil {
		return archiveapi.PageResult{}, err
	}
	if err := tx.Commit(); err != nil {
		return archiveapi.PageResult{}, err
	}
	return result, nil
}
