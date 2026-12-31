package query

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strconv"

	archive "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
)

// Reader 查询当前作品状态，按需通过 Archive 读取对象。
type Reader struct {
	MirrorImages bool
	db           projectDB
	Client       archive.WorkClient
	historyIndex workCache[[]archive.WorkVersion]
	assetIndex   workCache[[]string]
}

type projectDB interface {
	QueryContext(context.Context, string, ...any) (*sql.Rows, error)
	QueryRowContext(context.Context, string, ...any) *sql.Row
}

func New(db projectDB) (*Reader, error) {
	if db == nil {
		return nil, errors.New("database is required")
	}
	return &Reader{db: db}, nil
}

// 列表与详情仅复用当前源码版本的投影和关联，各自选择消费所需字段。
const currentVersionProjection = `
  'currentVersion', CASE WHEN v.version_id IS NULL THEN NULL ELSE jsonb_build_object(
    'versionId', v.version_id, 'format', v.format, 'byteSize', v.byte_size,
    'firstObservedAt', v.first_seen_at, 'sourceModifiedAt', modified.upstream_modified_at,
    'assetCount', v.asset_count, 'missingAssetCount', v.missing_asset_count,
    'complete', v.complete, 'onDemand', p.on_demand) END,
`

func (s *Reader) project(ctx context.Context, id int64, projection string) (api.ProjectResponse, error) {
	var raw []byte
	err := s.db.QueryRowContext(ctx, projection+" WHERE p.project_id = $1", id).Scan(&raw)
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

func (s *Reader) projects(ctx context.Context, filter ProjectFilter, projection string) ([]api.ProjectListItemResponse, error) {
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
	if filter.AuthorID != 0 {
		args = append(args, filter.AuthorID)
		after += " AND p.author_user_id = $" + strconv.Itoa(len(args))
	}
	rows, err := s.db.QueryContext(ctx, projection+`
WHERE `+after+`
 AND ($5 = '' OR $5 = CASE WHEN v.version_id IS NULL THEN 'unarchived' WHEN p.on_demand THEN 'on_demand' WHEN v.complete THEN 'complete' ELSE 'partial' END)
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
