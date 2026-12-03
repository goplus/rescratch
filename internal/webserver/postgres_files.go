package webserver

import (
	"context"
	"encoding/json"
)

// 完整 hash 使用主键条件；前缀最多取两项，只为区分唯一和冲突。
const fileVersionCTE = `WITH matches AS (
 SELECT project_id,version_id,format,byte_size,project_blob_id,first_seen_at,
 asset_count,missing_asset_count,complete FROM mirror.project_versions
 WHERE project_id=$1 AND (version_id=$2 OR (length($2)<64 AND left(version_id,length($2))=$2))
 ORDER BY version_id LIMIT 2), selected AS (SELECT * FROM matches LIMIT 1)
`

const sourceReferenceSQL = fileVersionCTE + `
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT jsonb_build_object('versionId',v.version_id,'format',v.format,'byteSize',v.byte_size,
 'file',CASE WHEN b.blob_id IS NULL THEN NULL ELSE jsonb_build_object(
 'blobId',b.blob_id,'byteSize',b.byte_size,'verificationStatus',b.verification_status) END)
 FROM selected v LEFT JOIN mirror.blobs b ON b.blob_id=v.project_blob_id)`

func (s *PostgreSQLReader) GetVersionSource(ctx context.Context, id int64, prefix string) (SourceReference, error) {
	var exists bool
	var count int64
	var raw []byte
	if err := s.db.QueryRowContext(ctx, sourceReferenceSQL, id, prefix).Scan(&exists, &count, &raw); err != nil {
		return SourceReference{}, err
	}
	if err := versionLookupError(exists, count); err != nil {
		return SourceReference{}, err
	}
	var source SourceReference
	err := json.Unmarshal(raw, &source)
	return source, err
}

const assetReferenceSQL = fileVersionCTE + `
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT va.status FROM selected v JOIN mirror.project_version_assets va
 ON va.project_id=$1 AND va.version_id=v.version_id AND va.md5ext=$3),
 (SELECT jsonb_build_object('blobId',b.blob_id,'byteSize',b.byte_size,'verificationStatus',b.verification_status)
 FROM selected v JOIN mirror.project_version_assets va
 ON va.project_id=$1 AND va.version_id=v.version_id AND va.md5ext=$3
 JOIN mirror.assets a ON a.md5ext=va.md5ext JOIN mirror.blobs b ON b.blob_id=a.blob_id)`

func (s *PostgreSQLReader) GetVersionAsset(ctx context.Context, id int64, prefix, md5ext string) (FileReference, error) {
	var exists bool
	var count int64
	var status *string
	var raw []byte
	if err := s.db.QueryRowContext(ctx, assetReferenceSQL, id, prefix, md5ext).Scan(&exists, &count, &status, &raw); err != nil {
		return FileReference{}, err
	}
	if err := versionLookupError(exists, count); err != nil {
		return FileReference{}, err
	}
	if status == nil {
		return FileReference{}, ErrAssetNotFound
	}
	switch *status {
	case "missing", "bad_hash", "lost":
		return FileReference{}, ErrAssetNotFound
	case "ok":
	default:
		return FileReference{}, ErrStorageUnavailable
	}
	if len(raw) == 0 {
		return FileReference{}, ErrArchivedObjectLost
	}
	var ref FileReference
	err := json.Unmarshal(raw, &ref)
	return ref, err
}

func versionLookupError(exists bool, count int64) error {
	if !exists {
		return ErrProjectNotFound
	}
	if count > 1 {
		return ErrAmbiguousVersion
	}
	if count == 0 {
		return ErrVersionNotFound
	}
	return nil
}
