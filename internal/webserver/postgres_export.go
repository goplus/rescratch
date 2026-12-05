package webserver

import (
	"context"
	"encoding/json"
	"time"

	api "github.com/goplus/rescratch/api/web"
	pack "github.com/goplus/rescratch/internal/export"
)

// 一次 SQL 固定源码、当前素材状态及首次源码观察时有效的脱敏元数据快照。
const exportPlanSQL = fileVersionCTE + `
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT jsonb_build_object('projectId',v.project_id,'versionId',v.version_id,'format',v.format,'firstObservedAt',v.first_seen_at,
 'assetCount',v.asset_count,'missingAssetCount',v.missing_asset_count,'complete',v.complete,
 'source',CASE WHEN b.blob_id IS NULL OR b.blob_kind<>'project' OR b.byte_size<>v.byte_size THEN NULL ELSE jsonb_build_object(
 'blobId',b.blob_id,'byteSize',b.byte_size,'hashAlgorithm',b.hash_algorithm,'contentHash',b.content_hash,'verificationStatus',b.verification_status) END,
 'metadata',CASE WHEN meta.blob_id IS NULL THEN NULL ELSE jsonb_build_object(
 'blobId',mb.blob_id,'byteSize',mb.byte_size,'hashAlgorithm',mb.hash_algorithm,'contentHash',mb.content_hash,'verificationStatus',
 CASE WHEN mb.blob_kind='raw_metadata' THEN mb.verification_status ELSE 'invalid' END) END,
 'assets',COALESCE(a.items,'[]'::jsonb))
 FROM selected v LEFT JOIN mirror.blobs b ON b.blob_id=v.project_blob_id
 LEFT JOIN LATERAL (SELECT rm.blob_id FROM mirror.raw_metadata_snapshots rm
 WHERE rm.project_id=v.project_id AND rm.observed_at<=v.first_seen_at
 AND NOT EXISTS (SELECT 1 FROM mirror.observations o WHERE rm.observed_at=v.first_seen_at
 AND o.project_id=v.project_id AND o.version_id=v.version_id AND o.result='ok'
 AND o.observed_at=v.first_seen_at AND o.observation_id<rm.source_observation_id)
 ORDER BY rm.observed_at DESC,rm.source_observation_id DESC LIMIT 1) meta ON true
 LEFT JOIN mirror.blobs mb ON mb.blob_id=meta.blob_id
 LEFT JOIN LATERAL (SELECT jsonb_agg(jsonb_build_object('md5ext',va.md5ext,'status',va.status,
 'file',CASE WHEN ab.blob_id IS NULL THEN NULL ELSE jsonb_build_object('blobId',ab.blob_id,'byteSize',ab.byte_size,
 'hashAlgorithm',ab.hash_algorithm,'contentHash',ab.content_hash,'verificationStatus',
 CASE WHEN ab.blob_kind='asset' THEN ab.verification_status ELSE 'invalid' END) END) ORDER BY va.md5ext) items
 FROM mirror.project_version_assets va LEFT JOIN mirror.assets asset ON asset.md5ext=va.md5ext
 LEFT JOIN mirror.blobs ab ON ab.blob_id=asset.blob_id
 WHERE va.project_id=v.project_id AND va.version_id=v.version_id) a ON true)`

func (s *PostgreSQLReader) GetExportPlan(ctx context.Context, id int64, prefix string) (pack.Plan, error) {
	var exists bool
	var count int64
	var raw []byte
	if err := s.db.QueryRowContext(ctx, exportPlanSQL, id, prefix).Scan(&exists, &count, &raw); err != nil {
		return pack.Plan{}, err
	}
	if err := versionLookupError(exists, count); err != nil {
		return pack.Plan{}, err
	}
	var data struct {
		ProjectID         int64      `json:"projectId"`
		VersionID         string     `json:"versionId"`
		Format            string     `json:"format"`
		FirstObservedAt   time.Time  `json:"firstObservedAt"`
		Source            *pack.File `json:"source"`
		Metadata          *pack.File `json:"metadata"`
		AssetCount        int        `json:"assetCount"`
		MissingAssetCount int        `json:"missingAssetCount"`
		Complete          bool       `json:"complete"`
		Assets            []struct {
			MD5Ext string     `json:"md5ext"`
			Status string     `json:"status"`
			File   *pack.File `json:"file"`
		} `json:"assets"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return pack.Plan{}, err
	}
	if data.Source == nil || data.AssetCount != len(data.Assets) {
		return pack.Plan{}, ErrStorageUnavailable
	}
	plan := pack.Plan{
		Manifest: api.ExportManifest{
			LayoutVersion:   1,
			ProjectID:       data.ProjectID,
			VersionID:       data.VersionID,
			Format:          data.Format,
			FirstObservedAt: data.FirstObservedAt,
			Assets:          []string{},
			MissingAssets:   []api.MissingAssetResponse{},
		},
		Files: []pack.File{},
	}
	source := *data.Source
	source.Path = pack.SourcePath(data.Format)
	plan.Files = append(plan.Files, source)
	if data.Metadata != nil {
		metadata := *data.Metadata
		metadata.Path = "source/project.json"
		plan.Files = append(plan.Files, metadata)
	}
	for _, asset := range data.Assets {
		plan.Manifest.Assets = append(plan.Manifest.Assets, asset.MD5Ext)
		switch asset.Status {
		case "ok":
			if asset.File == nil {
				return pack.Plan{}, ErrArchivedObjectLost
			}
			f := *asset.File
			f.Path = asset.MD5Ext
			plan.Files = append(plan.Files, f)
		case "missing", "bad_hash", "lost":
			plan.Manifest.MissingAssets = append(plan.Manifest.MissingAssets, api.MissingAssetResponse{MD5Ext: asset.MD5Ext, Reason: asset.Status})
		default:
			return pack.Plan{}, ErrStorageUnavailable
		}
	}
	if data.MissingAssetCount != len(plan.Manifest.MissingAssets) || data.Complete != (len(plan.Manifest.MissingAssets) == 0) {
		return pack.Plan{}, ErrStorageUnavailable
	}
	return plan, nil
}

func (s *PostgreSQLReader) CheckExport(ctx context.Context) error {
	// 使用真实导出投影检查全部依赖和列权限，但不读取业务记录。
	rows, err := s.db.QueryContext(ctx, exportPlanSQL+` WHERE false`, int64(0), "")
	if err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	return rows.Err()
}
