package read

import (
	"context"
	"encoding/json"
	"time"

	api "github.com/goplus/rescratch/api/web"
	pack "github.com/goplus/rescratch/internal/gitserver/export"
	"github.com/goplus/rescratch/internal/gitserver/storage"
	"github.com/goplus/rescratch/internal/source/scratch"
)

const versionFirstMetadata = `SELECT rm.blob_id FROM mirror.raw_metadata_snapshots rm
 WHERE rm.project_id=v.project_id AND rm.observed_at<=v.first_seen_at
 AND NOT EXISTS (SELECT 1 FROM mirror.observations o WHERE rm.observed_at=v.first_seen_at
 AND o.project_id=v.project_id AND o.version_id=v.version_id AND o.result='ok'
 AND o.observed_at=v.first_seen_at AND o.observation_id<rm.source_observation_id)
 ORDER BY rm.observed_at DESC,rm.source_observation_id DESC LIMIT 1`

// 一次 SQL 固定源码、当前素材状态及首次源码观察时有效的脱敏元数据快照。
const exportPlanSQL = fileVersionCTE + `
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT jsonb_build_object('projectId',v.project_id,'versionId',v.version_id,'format',v.format,'firstObservedAt',v.first_seen_at,
 'assetCount',v.asset_count,'missingAssetCount',v.missing_asset_count,'complete',v.complete,
 'source',v.project_blob_id,'byteSize',v.byte_size,'metadata',meta.blob_id,
 'assets',COALESCE(a.items,'[]'::jsonb))
 FROM selected v
 LEFT JOIN LATERAL (` + versionFirstMetadata + `) meta ON true
 LEFT JOIN LATERAL (SELECT jsonb_agg(jsonb_build_object('md5ext',va.md5ext,'status',va.status,
 'file',asset.blob_id) ORDER BY va.md5ext) items
 FROM mirror.project_version_assets va LEFT JOIN mirror.assets asset ON asset.md5ext=va.md5ext
 WHERE va.project_id=v.project_id AND va.version_id=v.version_id) a ON true)`

func (s *Reader) GetExportPlan(ctx context.Context, id int64, prefix string, historyID int64) (pack.Plan, error) {
	v, err := s.snapshot(ctx, id, prefix, historyID)
	if err != nil {
		return pack.Plan{}, err
	}
	if v != nil && v.Commit != "" {
		plan := v.export(id)
		if v.MetadataID != nil {
			ids := []int64{*v.MetadataID}
			found, err := s.storage.Describe(ctx, ids)
			if err != nil {
				return pack.Plan{}, err
			}
			info, ok := found[*v.MetadataID]
			if !ok {
				return pack.Plan{}, ErrArchivedObjectLost
			}
			meta := exportFile(info)
			meta.Path = "source/project.json"
			plan.Files = append(plan.Files, meta)
		}
		return plan, nil
	}
	if v != nil {
		if v.legacyMissing == nil {
			return pack.Plan{}, ErrHistorySnapshotUnavailable
		}
		prefix = v.Version
	}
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
		ProjectID         int64     `json:"projectId"`
		VersionID         string    `json:"versionId"`
		Format            string    `json:"format"`
		FirstObservedAt   time.Time `json:"firstObservedAt"`
		ByteSize          int64     `json:"byteSize"`
		Source            int64     `json:"source"`
		Metadata          *int64    `json:"metadata"`
		AssetCount        int       `json:"assetCount"`
		MissingAssetCount int       `json:"missingAssetCount"`
		Complete          bool      `json:"complete"`
		Assets            []struct {
			MD5Ext string `json:"md5ext"`
			Status string `json:"status"`
			File   *int64 `json:"file"`
		} `json:"assets"`
	}
	if err := json.Unmarshal(raw, &data); err != nil {
		return pack.Plan{}, err
	}
	if v != nil {
		data.Metadata = v.MetadataID
		data.MissingAssetCount = len(v.Missing)
		data.Complete = len(v.Missing) == 0
	}
	if data.Source == 0 || data.AssetCount != len(data.Assets) {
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
	ids := []int64{data.Source}
	if data.Metadata != nil {
		ids = append(ids, *data.Metadata)
	}
	for i := range data.Assets {
		asset := &data.Assets[i]
		asset.Status = v.legacyAssetStatus(asset.MD5Ext, asset.Status)
		if asset.Status == "ok" && asset.File != nil {
			ids = append(ids, *asset.File)
		}
	}
	found, err := s.storage.Describe(ctx, ids)
	if err != nil {
		return pack.Plan{}, err
	}
	source := exportFile(found[data.Source])
	if source.BlobID == 0 || source.ByteSize != data.ByteSize {
		return pack.Plan{}, ErrArchivedObjectLost
	}
	source.Path = scratch.SourcePath(data.Format)
	plan.Files = append(plan.Files, source)
	if data.Metadata != nil {
		metadata := exportFile(found[*data.Metadata])
		if metadata.BlobID == 0 {
			return pack.Plan{}, ErrArchivedObjectLost
		}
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
			f := exportFile(found[*asset.File])
			if f.BlobID == 0 {
				return pack.Plan{}, ErrArchivedObjectLost
			}
			f.Path = asset.MD5Ext
			// A later publication can point a legacy asset at a SHA-256 Storage object.
			// ZIP validation still checks the MD5 recorded in the source file.
			if f.HashAlgorithm == "sha256" && scratch.ValidMD5Ext(f.Path) {
				f.HashAlgorithm, f.ContentHash = "md5", f.Path[:32]
			}
			plan.Files = append(plan.Files, f)
		case "missing", "bad_hash", "lost":
			plan.Manifest.MissingAssets = append(plan.Manifest.MissingAssets, api.MissingAssetResponse{MD5Ext: asset.MD5Ext, Reason: asset.Status})
		default:
			return pack.Plan{}, ErrStorageUnavailable
		}
	}
	if data.MissingAssetCount != len(plan.Manifest.MissingAssets) || data.Complete != (len(plan.Manifest.MissingAssets) == 0) {
		if v != nil {
			return pack.Plan{}, ErrHistorySnapshotUnavailable
		}
		return pack.Plan{}, ErrStorageUnavailable
	}
	return plan, nil
}

func (s *Reader) CheckExport(ctx context.Context) error {
	// 使用真实导出投影检查全部依赖和列权限，但不读取业务记录。
	rows, err := s.db.QueryContext(ctx, exportPlanSQL+` WHERE false`, int64(0), "")
	if err != nil {
		return err
	}
	if err := rows.Close(); err != nil {
		return err
	}
	if err := rows.Err(); err != nil {
		return err
	}
	_, err = s.storage.Describe(ctx, nil)
	return err
}

func exportFile(info storage.BlobInfo) pack.File {
	return pack.File{BlobID: info.ID, ByteSize: info.Size, HashAlgorithm: info.Algorithm, ContentHash: info.Digest, VerificationStatus: info.Status}
}
