package webserver

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	api "github.com/goplus/rescratch/api/web"
)

// PostgreSQLReader 读取已有 mirror 业务表，不建表、不迁移、不写入。
// 项目查询使用一条 SQL 完成关联，避免一个响应混读多个数据库快照。
type PostgreSQLReader struct{ db projectDB }

type projectDB interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func NewPostgreSQLReader(db *sql.DB) (*PostgreSQLReader, error) {
	if db == nil {
		return nil, errors.New("database is required")
	}
	return &PostgreSQLReader{db: db}, nil
}

// 列表与详情仅复用当前源码版本的投影和关联，各自选择消费所需字段。
const currentVersionProjection = `
  'currentVersion', CASE WHEN v.version_id IS NULL THEN NULL ELSE jsonb_build_object(
    'versionId', v.version_id, 'format', v.format, 'byteSize', v.byte_size,
    'firstObservedAt', v.first_seen_at, 'sourceModifiedAt', modified.upstream_modified_at,
    'assetCount', v.asset_count, 'missingAssetCount', v.missing_asset_count,
    'complete', v.complete) END,
`

const projectCurrentJoins = `
FROM mirror.projects p
LEFT JOIN mirror.project_attribute_history thumb
  ON thumb.project_id=p.project_id AND thumb.valid_to IS NULL
LEFT JOIN mirror.project_versions v
  ON v.project_id = p.project_id AND v.version_id = p.current_version_id
LEFT JOIN LATERAL (
  SELECT o.upstream_modified_at FROM mirror.observations o
  WHERE o.project_id = p.project_id AND o.version_id = p.current_version_id AND o.result = 'ok'
  ORDER BY o.observed_at DESC, o.observation_id DESC LIMIT 1
) modified ON true
`

const projectListProjection = `
SELECT jsonb_strip_nulls(jsonb_build_object(
  'projectId', p.project_id, 'title', p.title,
  'authorUsername', p.author_username, 'status', p.status,
  'lastObservedAt', p.last_observed_at,
  'thumbnailPath', CASE WHEN thumb.thumbnail_blob_id IS NULL THEN NULL ELSE
    '/api/v1/projects/'||p.project_id||'/thumbnail' END,
` + currentVersionProjection + `
  'versionCount', (SELECT count(*) FROM mirror.project_versions cv WHERE cv.project_id = p.project_id)
))
` + projectCurrentJoins

const projectDetailProjection = `
SELECT jsonb_strip_nulls(jsonb_build_object(
  'projectId', p.project_id, 'title', p.title,
  'description', p.description, 'instructions', p.instructions,
  'authorUsername', p.author_username,
  'remixParentId', p.remix_parent_id, 'remixRootId', p.remix_root_id,
  'createdAt', p.created_at, 'sharedAt', p.shared_at,
  'firstSeenAt', p.first_seen_at, 'lastObservedAt', p.last_observed_at,
  'status', p.status,
  'thumbnailPath', CASE WHEN thumb.thumbnail_blob_id IS NULL THEN NULL ELSE
    '/api/v1/projects/'||p.project_id||'/thumbnail' END,
` + currentVersionProjection + `
  'metrics', CASE WHEN m.metric_id IS NULL THEN NULL ELSE jsonb_build_object(
    'observedAt', mo.observed_at,
    'views', m.views, 'loves', m.loves, 'favorites', m.favorites,
    'remixes', m.remixes, 'comments', m.comments) END
))
` + projectCurrentJoins + `
LEFT JOIN mirror.project_metric_history m ON m.project_id = p.project_id AND m.valid_to IS NULL
LEFT JOIN mirror.observations mo ON mo.observation_id = m.source_observation_id
`

func (s *PostgreSQLReader) Check(ctx context.Context) error {
	// 不只是 Ping：基础业务 schema 未准备好时不能报告就绪。
	for _, projection := range []string{projectListProjection, projectDetailProjection} {
		rows, err := s.db.QueryContext(ctx, projection+" WHERE false")
		if err != nil {
			return err
		}
		if err := rows.Close(); err != nil {
			return err
		}
		if err := rows.Err(); err != nil {
			return err
		}
	}
	return nil
}

func (s *PostgreSQLReader) GetProject(ctx context.Context, id int64) (api.ProjectResponse, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, projectDetailProjection+" WHERE p.project_id = $1", id).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return api.ProjectResponse{}, ErrProjectNotFound
	}
	if err != nil {
		return api.ProjectResponse{}, err
	}
	var result api.ProjectResponse
	if err := json.Unmarshal(raw, &result); err != nil {
		return api.ProjectResponse{}, err
	}
	return result, nil
}

func (s *PostgreSQLReader) ListProjects(ctx context.Context, filter ProjectFilter) ([]api.ProjectListItemResponse, error) {
	// strpos 实现字面子串，避免将用户的 %、_ 当作 SQL LIKE 通配符。
	after := "p.project_id > $1"
	order := "p.project_id ASC"
	args := []any{filter.AfterID, filter.Status, filter.Query, filter.Limit, filter.Source}
	if filter.Sort == "observed" {
		order = "p.last_observed_at DESC NULLS LAST, p.project_id ASC"
		after = `($1::bigint = 0
  OR p.last_observed_at < $6::timestamptz
  OR (p.last_observed_at IS NULL AND $6 IS NOT NULL)
  OR (p.last_observed_at IS NOT DISTINCT FROM $6 AND p.project_id > $1))`
		args = append(args, filter.AfterObserved)
	}
	rows, err := s.db.QueryContext(ctx, projectListProjection+`
WHERE `+after+`
 AND ($5 = '' OR $5 = CASE WHEN v.version_id IS NULL THEN 'unarchived' WHEN v.complete THEN 'complete' ELSE 'partial' END)
  AND ($2 = '' OR p.status = $2)
  AND ($3 = '' OR strpos(lower(coalesce(p.title, '')), lower($3)) > 0 OR p.project_id::text = $3)
ORDER BY `+order+` LIMIT $4`, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	items := make([]api.ProjectListItemResponse, 0)
	for rows.Next() {
		var raw []byte
		if err := rows.Scan(&raw); err != nil {
			return nil, err
		}
		var item api.ProjectListItemResponse
		if err := json.Unmarshal(raw, &item); err != nil {
			return nil, err
		}
		items = append(items, item)
	}
	return items, rows.Err()
}

func listItem(project api.ProjectResponse, count int64) api.ProjectListItemResponse {
	return api.ProjectListItemResponse{
		ProjectID:      project.ProjectID,
		Title:          project.Title,
		AuthorUsername: project.AuthorUsername,
		Status:         project.Status,
		ThumbnailPath:  project.ThumbnailPath,
		CurrentVersion: project.CurrentVersion,
		VersionCount:   count,
		LastObservedAt: project.LastObservedAt,
	}
}
