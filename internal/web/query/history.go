package query

import (
	"context"
	"encoding/json"
	"time"

	api "github.com/goplus/rescratch/api/web"
)

const historyEventProjection = `jsonb_strip_nulls(jsonb_build_object(
 'historyId',h.history_id,'versionId',h.version_id,'previousVersionId',h.previous_version_id,
 'observedAt',h.observed_at,'sourceModifiedAt',h.upstream_modified_at,'reason',h.reason,
 'observedComplete',o.files_complete))`

const historyJoins = `
 FROM mirror.version_history h
 JOIN mirror.observations o ON o.observation_id=h.observation_id AND o.project_id=h.project_id
`

const historyListSQL = `
SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),
 COALESCE((SELECT jsonb_agg(item ORDER BY at DESC,id DESC) FROM (
 SELECT (` + historyEventProjection + ` || jsonb_build_object('observationId',h.observation_id)) AS item,h.observed_at AS at,h.observation_id AS id
` + historyJoins + `
 WHERE h.project_id=$1
 AND ($2::timestamptz IS NULL OR (h.observed_at >= $2 AND h.observed_at < $3))
 AND ($4::timestamptz IS NULL OR (h.observed_at,h.observation_id)<($4,$5))
 ORDER BY h.observed_at DESC,h.observation_id DESC LIMIT $6
 ) page),'[]'::jsonb)`

func (s *Reader) ListProjectVersions(ctx context.Context, id int64, filter HistoryFilter) ([]HistoryItem, error) {
	var start, end, before *time.Time
	if filter.Date != "" {
		day, err := time.Parse("2006-01-02", filter.Date)
		if err != nil {
			return nil, err
		}
		next := day.AddDate(0, 0, 1)
		start, end = &day, &next
	}
	if !filter.BeforeAt.IsZero() {
		before = &filter.BeforeAt
	}
	var exists bool
	var raw []byte
	err := s.db.QueryRowContext(ctx, historyListSQL, id, start, end, before, filter.BeforeObservationID, filter.Limit).Scan(&exists, &raw)
	if err != nil {
		return nil, err
	}
	if !exists {
		return nil, ErrProjectNotFound
	}
	var items []HistoryItem
	err = json.Unmarshal(raw, &items)
	return items, err
}

func (s *Reader) ResolveRevision(ctx context.Context, id int64, rev Revision) (api.ResolveRevisionResponse, error) {
	const query = `WITH matches AS (
 SELECT version_id FROM mirror.project_versions
 WHERE project_id=$1 AND $2<>'' AND left(version_id,length($2))=$2 LIMIT 2)
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),
 (SELECT count(*) FROM matches),
 (SELECT jsonb_build_object('projectId',h.project_id,'historyId',h.history_id,
 'versionId',h.version_id,'observedAt',h.observed_at)
 FROM mirror.version_history h WHERE h.project_id=$1
 AND ($2='' OR h.version_id IN (SELECT version_id FROM matches))
 AND ($3::timestamptz IS NULL OR h.observed_at<=$3)
 ORDER BY h.observed_at DESC,h.observation_id DESC LIMIT 1 OFFSET $4)`
	var exists bool
	var count int64
	var raw []byte
	err := s.db.QueryRowContext(ctx, query, id, rev.Prefix, rev.At, rev.Offset).Scan(&exists, &count, &raw)
	if err != nil {
		return api.ResolveRevisionResponse{}, err
	}
	if !exists {
		return api.ResolveRevisionResponse{}, ErrProjectNotFound
	}
	if count > 1 {
		return api.ResolveRevisionResponse{}, ErrAmbiguousVersion
	}
	if len(raw) == 0 {
		return api.ResolveRevisionResponse{}, ErrVersionNotFound
	}
	var result api.ResolveRevisionResponse
	err = json.Unmarshal(raw, &result)
	return result, err
}

const historyDetailSQL = `SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),
 (SELECT jsonb_strip_nulls(jsonb_build_object('projectId',h.project_id,
 'event',` + historyEventProjection + `,'runId',o.run_id,
 'missingAssets',o.missing_assets,
 'attributes',CASE WHEN o.publisher_id IS NOT NULL THEN CASE WHEN o.attributes IS NULL THEN NULL ELSE jsonb_build_object(
 'title',o.attributes->>'title','description',o.attributes->>'description','instructions',o.attributes->>'instructions',
 'thumbnailPath',CASE WHEN o.thumbnail_blob_id IS NOT NULL THEN '/api/v1/projects/'||h.project_id||'/thumbnail?historyId='||h.history_id END) END
 WHEN a.attribute_id IS NULL THEN NULL ELSE jsonb_build_object(
 'title',a.title,'description',a.description,'instructions',a.instructions,
 'thumbnailPath',CASE WHEN a.thumbnail_blob_id IS NULL THEN NULL ELSE
 '/api/v1/projects/'||h.project_id||'/thumbnail?historyId='||h.history_id END) END,
 'metrics',CASE WHEN o.publisher_id IS NOT NULL THEN o.metrics || jsonb_build_object('observedAt',o.observed_at) WHEN m.metric_id IS NULL THEN NULL ELSE jsonb_build_object(
 'observedAt',mo.observed_at,'views',m.views,'loves',m.loves,'favorites',m.favorites,
 'remixes',m.remixes,'comments',m.comments) END))
` + historyJoins + `
 LEFT JOIN LATERAL (SELECT * FROM mirror.project_attribute_history a
 WHERE a.project_id=h.project_id AND a.valid_from<=h.observed_at
 AND (a.valid_to IS NULL OR h.observed_at<a.valid_to)
 ORDER BY a.valid_from DESC LIMIT 1) a ON true
 LEFT JOIN LATERAL (SELECT * FROM mirror.project_metric_history m
 WHERE m.project_id=h.project_id AND m.valid_from<=h.observed_at
 AND (m.valid_to IS NULL OR h.observed_at<m.valid_to)
 ORDER BY m.valid_from DESC LIMIT 1) m ON true
 LEFT JOIN mirror.observations mo ON mo.observation_id=m.source_observation_id AND mo.project_id=h.project_id
 WHERE h.project_id=$1 AND h.history_id=$2)`

func (s *Reader) GetHistoryEvent(ctx context.Context, id, historyID int64) (api.ProjectHistoryDetailResponse, error) {
	var exists bool
	var raw []byte
	err := s.db.QueryRowContext(ctx, historyDetailSQL, id, historyID).Scan(&exists, &raw)
	if err != nil {
		return api.ProjectHistoryDetailResponse{}, err
	}
	if !exists {
		return api.ProjectHistoryDetailResponse{}, ErrProjectNotFound
	}
	if len(raw) == 0 {
		return api.ProjectHistoryDetailResponse{}, ErrHistoryNotFound
	}
	var result api.ProjectHistoryDetailResponse
	if err := json.Unmarshal(raw, &result); err != nil {
		return result, err
	}
	return result, nil
}

func (s *Reader) GetVersion(ctx context.Context, id int64, prefix string, historyID int64) (api.ProjectVersionDetailResponse, error) {
	v, err := s.snapshot(ctx, id, prefix, historyID, false)
	if err != nil {
		return api.ProjectVersionDetailResponse{}, err
	}
	if v.UnknownFiles {
		return api.ProjectVersionDetailResponse{}, ErrHistorySnapshotUnavailable
	}
	return v.detail(id, historyID), nil
}

func (s *Reader) GetThumbnail(ctx context.Context, id int64, historyID *int64) (FileReference, error) {
	const query = `WITH event AS (SELECT h.observed_at,o.publisher_id,o.thumbnail_blob_id
 FROM mirror.version_history h JOIN mirror.observations o USING (observation_id,project_id) WHERE h.project_id=$1 AND h.history_id=$2)
 , attachment AS (SELECT CASE WHEN EXISTS(SELECT 1 FROM event WHERE publisher_id IS NOT NULL)
 THEN (SELECT thumbnail_blob_id FROM event) ELSE (SELECT a.thumbnail_blob_id FROM mirror.project_attribute_history a
 WHERE a.project_id=$1 AND (($2::bigint IS NULL AND a.valid_to IS NULL) OR
 ($2 IS NOT NULL AND a.valid_from<=(SELECT observed_at FROM event)
 AND (a.valid_to IS NULL OR (SELECT observed_at FROM event)<a.valid_to)))
 ORDER BY a.valid_from DESC LIMIT 1) END AS id)
 SELECT p.project_id IS NOT NULL, $2::bigint IS NULL OR EXISTS(SELECT 1 FROM event),
 a.id IS NOT NULL, coalesce(p.repo_id,'scratch-'||p.project_id), r.sha256, b.byte_size,b.verification_status
 FROM attachment a LEFT JOIN mirror.projects p ON p.project_id=$1
 LEFT JOIN mirror.repository_objects r ON r.repo_id=coalesce(p.repo_id,'scratch-'||p.project_id) AND r.blob_id=a.id
 LEFT JOIN mirror.blobs b ON b.blob_id=r.blob_id`
	var project, event, attached bool
	var repo, sha, status *string
	var size *int64
	err := s.db.QueryRowContext(ctx, query, id, historyID).Scan(&project, &event, &attached, &repo, &sha, &size, &status)
	if err != nil {
		return FileReference{}, err
	}
	if !project {
		return FileReference{}, ErrProjectNotFound
	}
	if !event {
		return FileReference{}, ErrHistoryNotFound
	}
	if !attached {
		return FileReference{}, ErrThumbnailNotFound
	}
	if sha == nil {
		return FileReference{}, ErrArchivedObjectLost
	}
	return FileReference{RepoID: *repo, SHA256: *sha, ByteSize: *size, VerificationStatus: *status}, nil
}

// CheckHistory 验证新增业务查询依赖；不检查 Storage 对象是否物理存在。
func (s *Reader) CheckHistory(ctx context.Context) error {
	const query = `SELECT h.history_id,h.previous_version_id,h.observed_at,h.upstream_modified_at,h.reason,
 o.run_id,o.files_complete,o.missing_assets,v.repo_id,v.commit_id,
 a.valid_from,a.valid_to,a.title,a.description,a.instructions,a.thumbnail_blob_id,
 m.valid_from,m.valid_to,va.md5ext,va.status,asset.content_sha256,c.files,r.sha256,b.byte_size,b.verification_status
 FROM mirror.version_history h
 JOIN mirror.observations o ON o.observation_id=h.observation_id
 JOIN mirror.project_versions v ON v.project_id=h.project_id AND v.version_id=h.version_id
 JOIN mirror.project_attribute_history a ON a.project_id=h.project_id
 JOIN mirror.project_metric_history m ON m.project_id=h.project_id
 JOIN mirror.project_version_assets va ON va.project_id=v.project_id AND va.version_id=v.version_id
 JOIN mirror.assets asset ON asset.md5ext=va.md5ext
 JOIN mirror.repository_commits c ON (c.repo_id,c.commit_id)=(v.repo_id,v.commit_id)
 JOIN mirror.commit_file_paths paths ON (paths.repo_id,paths.commit_id,paths.path)=(v.repo_id,v.commit_id,va.md5ext)
 JOIN mirror.repository_objects r ON r.repo_id=v.repo_id AND r.sha256=asset.content_sha256
 JOIN mirror.blobs b ON b.blob_id=r.blob_id
 WHERE false`
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	return rows.Err()
}
