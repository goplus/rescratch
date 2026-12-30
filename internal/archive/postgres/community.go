package postgres

import (
	"bytes"
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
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
	if _, err := s.db.ExecContext(ctx, `INSERT INTO mirror.repositories(repo_id) VALUES($1) ON CONFLICT DO NOTHING`, repo); err != nil {
		return 0, err
	}
	if _, err := s.upload(ctx, repo, digest, "", size, bytes.NewReader(data), archivebase.BlobKindAvatar); err != nil {
		return 0, err
	}
	var id int64
	err := s.db.QueryRowContext(ctx, `SELECT b.blob_id FROM mirror.repository_objects r JOIN mirror.blobs b USING(blob_id)
 WHERE r.repo_id=$1 AND r.sha256=$2 AND b.byte_size=$3 AND b.verification_status='verified' AND b.storage_encoding='identity'`, repo, digest, size).Scan(&id)
	return id, err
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
 ON CONFLICT(user_id) DO UPDATE SET username=excluded.username WHERE u.username IS DISTINCT FROM excluded.username
 RETURNING `+missingAvatar, id, a.UserID, a.Username).Scan(&result.MissingAvatar)
	if errors.Is(err, sql.ErrNoRows) {
		// 未更新的冲突行没有 RETURNING 结果，仍需核对作品与作者的关联。
		err = s.db.QueryRowContext(ctx, `SELECT `+missingAvatar+` FROM mirror.users u
 JOIN mirror.projects p ON p.author_user_id=u.user_id
 WHERE p.project_id=$1 AND p.status='active' AND u.user_id=$2 AND u.username=$3
 AND (p.author_username IS NULL OR p.author_username=$3)`, id, a.UserID, a.Username).Scan(&result.MissingAvatar)
	}
	if errors.Is(err, sql.ErrNoRows) {
		return result, ErrInvalidArgument
	}
	if err == nil && result.MissingAvatar && len(a.Avatar) > 0 {
		err = s.saveAvatar(ctx, id, a.UserID, a.Avatar)
		result.MissingAvatar = err != nil
	}
	return result, err
}

func (s *Service) saveAvatar(ctx context.Context, id, uid int64, data []byte) error {
	blobID, err := s.objects.UploadAvatar(ctx, archive.ProjectRepoID(id), data)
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
	// 旧客户端不传操作号时仍按评论编号去重。新客户端在同一事务内冻结页计数。
	var digest string
	if page.OperationID != "" {
		key, err := uuid.Parse(page.OperationID)
		if err != nil || key == uuid.Nil || key.String() != page.OperationID {
			return result, ErrInvalidArgument
		}
		raw, err := json.Marshal(page.Items)
		if err != nil {
			return result, err
		}
		digest = fmt.Sprintf("%x", sha256.Sum256(raw))
		if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock(hashtextextended($1,12))`, page.OperationID); err != nil {
			return result, err
		}
		var same bool
		err = tx.QueryRowContext(ctx, `SELECT project_id=$2 AND request_sha256=$3,added,duplicate,skipped
			FROM mirror.comment_page_receipts WHERE operation_id=$1`, page.OperationID, id, digest).
			Scan(&same, &result.Added, &result.Duplicate, &result.Skipped)
		if err == nil {
			if !same {
				return archiveapi.PageResult{}, archive.ErrOperationMismatch
			}
			return result, nil
		}
		if !errors.Is(err, sql.ErrNoRows) {
			return result, err
		}
	}
	var valid bool
	err = tx.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1 AND status='active')`, id).Scan(&valid)
	if err != nil {
		return result, err
	}
	if !valid {
		return result, ErrInvalidArgument
	}
	var users, comments []int64
	var names, contents []string
	var created []time.Time
	for _, c := range page.Items {
		if c.CommentID <= 0 || c.UserID <= 0 || c.CreatedAt.IsZero() || strings.TrimSpace(c.Username) == "" || strings.TrimSpace(c.Content) == "" {
			result.Skipped++
			continue
		}
		users = append(users, c.UserID)
		names = append(names, c.Username)
		comments = append(comments, c.CommentID)
		contents = append(contents, c.Content)
		created = append(created, c.CreatedAt)
	}
	if len(comments) > 0 {
		// 按 ID 顺序写入，减少并发处理重叠用户时的锁竞争。同一 ID 保留页内首条。
		_, err := tx.ExecContext(ctx, `INSERT INTO mirror.users(user_id,username)
 SELECT uid,name FROM unnest($1::bigint[],$2::text[]) WITH ORDINALITY AS u(uid,name,pos)
 ORDER BY uid,pos ON CONFLICT DO NOTHING`, pq.Array(users), pq.Array(names))
		if err != nil {
			return archiveapi.PageResult{}, err
		}
		rows, err := tx.ExecContext(ctx, `INSERT INTO mirror.comments(project_id,comment_id,user_id,content,created_at)
 SELECT $1,cid,uid,body,created FROM unnest($2::bigint[],$3::bigint[],$4::text[],$5::timestamptz[])
 WITH ORDINALITY AS c(cid,uid,body,created,pos) ORDER BY cid,pos ON CONFLICT(project_id,comment_id) DO NOTHING`,
			id, pq.Array(comments), pq.Array(users), pq.Array(contents), pq.Array(created))
		if err != nil {
			return archiveapi.PageResult{}, err
		}
		added, err := rows.RowsAffected()
		if err != nil {
			return archiveapi.PageResult{}, err
		}
		result.Added = int(added)
		result.Duplicate = len(comments) - result.Added
	}
	if page.OperationID != "" {
		_, err = tx.ExecContext(ctx, `INSERT INTO mirror.comment_page_receipts(operation_id,project_id,request_sha256,added,duplicate,skipped)
			VALUES($1,$2,$3,$4,$5,$6)`, page.OperationID, id, digest, result.Added, result.Duplicate, result.Skipped)
		if err != nil {
			return archiveapi.PageResult{}, err
		}
	}
	if err := tx.Commit(); err != nil {
		return archiveapi.PageResult{}, err
	}
	return result, nil
}
