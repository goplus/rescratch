package query

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
)

var (
	ErrUserNotFound   = errors.New("user not found")
	ErrAvatarNotFound = errors.New("avatar not found")
)

type CommentFilter struct {
	ProjectID int64
	AfterAt   time.Time
	AfterID   int64
	Limit     int
}

func visibleUser(alias string) string {
	return `(EXISTS (SELECT 1 FROM mirror.projects p WHERE p.author_user_id = ` + alias + `.user_id AND p.status = 'active')
 OR EXISTS (SELECT 1 FROM mirror.root_comments c JOIN mirror.projects p USING (project_id)
 WHERE c.user_id = ` + alias + `.user_id AND p.status = 'active'))`
}

const avatarObjects = `mirror.blobs b JOIN mirror.repository_objects r ON r.blob_id = b.blob_id`

var usableAvatar = `(b.blob_kind = 'avatar' OR b.blob_kind = 'repository') AND b.verification_status = 'verified'
 AND b.byte_size BETWEEN 1 AND ` + strconv.Itoa(scratch.MaxAvatarBytes)

func avatarPath(alias string) string {
	return `CASE WHEN EXISTS (SELECT 1 FROM ` + avatarObjects + ` WHERE b.blob_id = ` + alias + `.avatar_blob_id AND ` + usableAvatar + `)
 THEN '/api/v1/users/' || ` + alias + `.user_id || '/avatar' END`
}

func (s *Reader) avatarPath(alias string) string {
	if !s.MirrorImages {
		return avatarPath(alias)
	}
	return "'/api/v1/users/' || " + alias + ".user_id || '/avatar'"
}
func (s *Reader) userSummary(alias string) string {
	return `jsonb_build_object('userId', ` + alias + `.user_id, 'username', ` + alias + `.username, 'avatarPath', ` + s.avatarPath(alias) + `)`
}

func (s *Reader) ListAuthors(ctx context.Context, after int64, limit int) ([]api.UserResponse, error) {
	// 先按作者聚合作品，再分页，避免同一作者跨页重复出现。
	var raw []byte
	err := s.db.QueryRowContext(ctx, `WITH authors AS (
 SELECT u.user_id, u.username, u.avatar_blob_id, count(*) AS project_count
 FROM mirror.projects p JOIN mirror.users u ON u.user_id = p.author_user_id
 WHERE p.status = 'active' AND u.user_id > $1 AND p.author_user_id > $1
 GROUP BY u.user_id ORDER BY u.user_id LIMIT $2
 ) SELECT COALESCE(jsonb_agg(`+s.userSummary("a")+` || jsonb_build_object('projectCount', a.project_count)
 ORDER BY a.user_id), '[]'::jsonb) FROM authors a`, after, limit).Scan(&raw)
	if err != nil {
		return nil, err
	}
	var authors []api.UserResponse
	err = json.Unmarshal(raw, &authors)
	return authors, err
}

func (s *Reader) GetUser(ctx context.Context, id int64) (api.UserResponse, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, `SELECT `+s.userSummary("u")+` || jsonb_build_object(
 'projectCount', (SELECT count(*) FROM mirror.projects p WHERE p.author_user_id = u.user_id AND p.status = 'active'))
 FROM mirror.users u WHERE u.user_id = $1 AND `+visibleUser("u"), id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return api.UserResponse{}, ErrUserNotFound
	}
	if err != nil {
		return api.UserResponse{}, err
	}
	var user api.UserResponse
	err = json.Unmarshal(raw, &user)
	return user, err
}

func (s *Reader) GetAvatar(ctx context.Context, id int64) (FileReference, error) {
	if s.MirrorImages {
		var visible bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS (SELECT 1 FROM mirror.users u WHERE u.user_id=$1 AND `+visibleUser("u")+`)`, id).Scan(&visible); err != nil {
			return FileReference{}, err
		}
		if !visible {
			return FileReference{}, ErrAvatarNotFound
		}
		return s.image(ctx, id, "avatar", ErrAvatarNotFound)
	}
	var ref FileReference
	err := s.db.QueryRowContext(ctx, `SELECT r.repo_id, r.sha256, b.byte_size, b.verification_status
 FROM mirror.users u JOIN (`+avatarObjects+`) ON b.blob_id = u.avatar_blob_id
 WHERE u.user_id = $1 AND `+usableAvatar+` AND `+visibleUser("u")+`
 ORDER BY (r.repo_id ~ '^scratch-[1-9][0-9]{0,18}$') DESC, r.repo_id, r.sha256 LIMIT 1`, id).Scan(&ref.RepoID, &ref.SHA256, &ref.ByteSize, &ref.VerificationStatus)
	if errors.Is(err, sql.ErrNoRows) {
		return FileReference{}, ErrAvatarNotFound
	}
	return ref, err
}

func (s *Reader) ListComments(ctx context.Context, filter CommentFilter) (api.ListCommentsResponse, error) {
	var afterAt *time.Time
	if filter.AfterID != 0 {
		afterAt = &filter.AfterAt
	}
	var page api.ListCommentsResponse
	var projectExists bool
	var raw []byte
	err := s.db.QueryRowContext(ctx, `WITH project AS (
 SELECT project_id,author_user_id FROM mirror.projects WHERE project_id=$1 AND status='active'
 ), page AS (
 SELECT c.*,p.author_user_id FROM project p JOIN mirror.root_comments c USING(project_id)
 WHERE $2::timestamptz IS NULL OR (c.created_at,c.comment_id)<($2,$3::bigint)
 ORDER BY c.created_at DESC,c.comment_id DESC LIMIT $4
 ) SELECT EXISTS(SELECT 1 FROM project),
 CASE WHEN $2 IS NULL AND EXISTS(SELECT 1 FROM project) THEN (SELECT count(*) FROM mirror.root_comments WHERE project_id=$1) END,
 COALESCE((SELECT jsonb_agg(jsonb_build_object('commentId',c.comment_id,'author',`+s.userSummary("u")+`,
 'content',c.content,'createdAt',c.created_at,'isProjectAuthor',COALESCE(c.user_id=c.author_user_id,false))
 ORDER BY c.created_at DESC,c.comment_id DESC) FROM page c JOIN mirror.users u USING(user_id)),'[]'::jsonb)`,
		filter.ProjectID, afterAt, filter.AfterID, filter.Limit).Scan(&projectExists, &page.CollectedCommentCount, &raw)
	if err != nil {
		return page, err
	}
	if !projectExists {
		return page, ErrProjectNotFound
	}
	err = json.Unmarshal(raw, &page.Items)
	return page, err
}
