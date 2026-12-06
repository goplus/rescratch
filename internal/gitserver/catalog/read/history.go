package read

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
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

const versionDetailSQL = `WITH matches AS (
 SELECT project_id,version_id,format,byte_size,first_seen_at,asset_count,missing_asset_count,complete
 FROM mirror.project_versions WHERE project_id=$1 AND left(version_id,length($2))=$2
 ORDER BY version_id LIMIT 2), selected AS (SELECT * FROM matches LIMIT 1)
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT jsonb_strip_nulls(jsonb_build_object(
 'projectId',v.project_id,'version',jsonb_build_object(
 'versionId',v.version_id,'format',v.format,'byteSize',v.byte_size,'firstObservedAt',v.first_seen_at,
 'sourceModifiedAt',(SELECT upstream_modified_at FROM mirror.observations
 WHERE project_id=v.project_id AND version_id=v.version_id AND result='ok'
 ORDER BY observed_at DESC,observation_id DESC LIMIT 1),
 'assetCount',v.asset_count,'missingAssetCount',v.missing_asset_count,'complete',v.complete),
 'assets',COALESCE(a.items,'[]'::jsonb),'blobIds',COALESCE(a.ids,'[]'::jsonb)))
 FROM selected v
 LEFT JOIN LATERAL (
 SELECT jsonb_agg(jsonb_strip_nulls(jsonb_build_object('md5ext',va.md5ext,'status',va.status,
 'blobId',asset.blob_id)) ORDER BY va.md5ext) AS items,
 jsonb_agg(coalesce(asset.blob_id,0) ORDER BY va.md5ext) AS ids
 FROM mirror.project_version_assets va
 LEFT JOIN mirror.assets asset ON asset.md5ext=va.md5ext
 WHERE va.project_id=v.project_id AND va.version_id=v.version_id
 ) a ON true)`

func (s *Reader) GetVersion(ctx context.Context, id int64, prefix string, historyID int64) (api.ProjectVersionDetailResponse, error) {
	v, err := s.snapshot(ctx, id, prefix, historyID)
	if err != nil {
		return api.ProjectVersionDetailResponse{}, err
	}
	if v != nil {
		if v.Commit != "" {
			return v.detail(id, historyID), nil
		}
		if v.legacyMissing == nil {
			return api.ProjectVersionDetailResponse{}, ErrHistorySnapshotUnavailable
		}
		prefix = v.Version
	}
	var exists bool
	var count int64
	var raw []byte
	err = s.db.QueryRowContext(ctx, versionDetailSQL, id, prefix).Scan(&exists, &count, &raw)
	if err != nil {
		return api.ProjectVersionDetailResponse{}, err
	}
	if !exists {
		return api.ProjectVersionDetailResponse{}, ErrProjectNotFound
	}
	if count > 1 {
		return api.ProjectVersionDetailResponse{}, ErrAmbiguousVersion
	}
	if count == 0 {
		return api.ProjectVersionDetailResponse{}, ErrVersionNotFound
	}
	// blobIds 与 assets 同序，一次解码即可拿到引用，不必再解一遍 JSON。
	var payload struct {
		api.ProjectVersionDetailResponse
		BlobIDs []int64 `json:"blobIds"`
	}
	if err := json.Unmarshal(raw, &payload); err != nil {
		return payload.ProjectVersionDetailResponse, err
	}
	detail := payload.ProjectVersionDetailResponse
	ids := make([]int64, 0, len(payload.BlobIDs))
	for _, blobID := range payload.BlobIDs {
		if blobID != 0 {
			ids = append(ids, blobID)
		}
	}
	var sizes map[int64]int64
	if len(ids) > 0 {
		sizes, err = s.storage.Sizes(ctx, ids)
		if err != nil {
			return detail, err
		}
	}
	if v != nil {
		detail.Version.SourceModifiedAt = v.Modified
		detail.Version.MissingAssetCount = int32(len(v.Missing))
		detail.Version.Complete = len(v.Missing) == 0
	}
	detail.MissingAssets = []api.MissingAssetResponse{}
	for i := range detail.Assets {
		asset := &detail.Assets[i]
		asset.Status = v.legacyAssetStatus(asset.MD5Ext, asset.Status)
		blobID := int64(0)
		if i < len(payload.BlobIDs) {
			blobID = payload.BlobIDs[i]
		}
		if size, ok := sizes[blobID]; ok && blobID != 0 && (v == nil || asset.Status == "ok") {
			asset.ByteSize = new(size)
		}
		if !scratch.ValidMD5Ext(asset.MD5Ext) {
			return api.ProjectVersionDetailResponse{}, ErrStorageUnavailable
		}
		switch asset.Status {
		case "ok":
			asset.DownloadPath = fmt.Sprintf("/api/v1/projects/%d/versions/%s/assets/%s", id, detail.Version.VersionID, asset.MD5Ext)
			if historyID != 0 {
				asset.DownloadPath += fmt.Sprintf("?historyId=%d", historyID)
			}
			asset.ContentType = scratch.AssetContentType(asset.MD5Ext)
		case "missing", "bad_hash", "lost":
			detail.MissingAssets = append(detail.MissingAssets, api.MissingAssetResponse{MD5Ext: asset.MD5Ext, Reason: asset.Status})
		default:
			return api.ProjectVersionDetailResponse{}, ErrStorageUnavailable
		}
	}
	if v != nil && len(detail.MissingAssets) != len(v.Missing) {
		return api.ProjectVersionDetailResponse{}, ErrHistorySnapshotUnavailable
	}
	return detail, nil
}

func (s *Reader) GetThumbnail(ctx context.Context, id int64, historyID *int64) (FileReference, error) {
	const query = `WITH event AS (SELECT h.observed_at,o.publisher_id,o.thumbnail_blob_id
 FROM mirror.version_history h JOIN mirror.observations o USING (observation_id,project_id) WHERE h.project_id=$1 AND h.history_id=$2)
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),
 ($2::bigint IS NULL OR EXISTS(SELECT 1 FROM event)),
 CASE WHEN EXISTS(SELECT 1 FROM event WHERE publisher_id IS NOT NULL)
 THEN (SELECT thumbnail_blob_id FROM event) ELSE (SELECT a.thumbnail_blob_id FROM mirror.project_attribute_history a
 WHERE a.project_id=$1 AND (($2::bigint IS NULL AND a.valid_to IS NULL) OR
 ($2 IS NOT NULL AND a.valid_from<=(SELECT observed_at FROM event)
 AND (a.valid_to IS NULL OR (SELECT observed_at FROM event)<a.valid_to)))
 ORDER BY a.valid_from DESC LIMIT 1) END`
	var project, event bool
	var blob *int64
	err := s.db.QueryRowContext(ctx, query, id, historyID).Scan(&project, &event, &blob)
	if err != nil {
		return FileReference{}, err
	}
	if !project {
		return FileReference{}, ErrProjectNotFound
	}
	if !event {
		return FileReference{}, ErrHistoryNotFound
	}
	if blob == nil {
		return FileReference{}, ErrThumbnailNotFound
	}
	return s.blob(ctx, *blob)
}

// CheckHistory 验证新增业务查询依赖；不检查 Storage 对象是否物理存在。
func (s *Reader) CheckHistory(ctx context.Context) error {
	const query = `SELECT h.history_id,h.previous_version_id,h.observed_at,h.upstream_modified_at,h.reason,
 o.run_id,o.files_complete,o.missing_assets,v.project_blob_id,
 a.valid_from,a.valid_to,a.title,a.description,a.instructions,a.thumbnail_blob_id,
 m.valid_from,m.valid_to,va.md5ext,va.status,asset.blob_id
 FROM mirror.version_history h
 JOIN mirror.observations o ON o.observation_id=h.observation_id
 JOIN mirror.project_versions v ON v.project_id=h.project_id AND v.version_id=h.version_id
 JOIN mirror.project_attribute_history a ON a.project_id=h.project_id
 JOIN mirror.project_metric_history m ON m.project_id=h.project_id
 JOIN mirror.project_version_assets va ON va.project_id=v.project_id AND va.version_id=v.version_id
 JOIN mirror.assets asset ON asset.md5ext=va.md5ext
 WHERE false`
	rows, err := s.db.QueryContext(ctx, query)
	if err != nil {
		return err
	}
	defer rows.Close()
	return rows.Err()
}
