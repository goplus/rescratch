package read

import (
	"context"
	"encoding/json"

	"github.com/goplus/rescratch/internal/source/scratch"
)

// 完整 hash 使用主键条件；前缀最多取两项，只为区分唯一和冲突。
const fileVersionCTE = `WITH matches AS (
 SELECT project_id,version_id,format,byte_size,repo_id,commit_id,project_blob_id,first_seen_at,
 asset_count,missing_asset_count,complete FROM mirror.project_versions
 WHERE project_id=$1 AND (version_id=$2 OR (length($2)<64 AND left(version_id,length($2))=$2))
 ORDER BY version_id LIMIT 2), selected AS (SELECT * FROM matches LIMIT 1)
`

const sourceReferenceSQL = fileVersionCTE + `
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT jsonb_build_object('versionId',v.version_id,'format',v.format,'byteSize',v.byte_size,
 'file',jsonb_build_object('blobId',v.project_blob_id)) FROM selected v)`

func (s *Reader) GetVersionSource(ctx context.Context, id int64, prefix string, historyID int64) (SourceReference, error) {
	v, err := s.snapshot(ctx, id, prefix, historyID)
	if err != nil {
		return SourceReference{}, err
	}
	if v != nil {
		var ref FileReference
		if v.Commit != "" {
			ref, err = v.file(scratch.SourcePath(v.Format))
		} else {
			ref, err = s.blob(ctx, v.SourceBlobID)
		}
		if err != nil {
			return SourceReference{}, err
		}
		return SourceReference{VersionID: v.Version, Format: v.Format, ByteSize: v.Size, File: &ref}, nil
	}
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
	err = json.Unmarshal(raw, &source)
	if err == nil && source.File != nil {
		ref, e := s.blob(ctx, source.File.BlobID)
		return SourceReference{VersionID: source.VersionID, Format: source.Format, ByteSize: source.ByteSize, File: &ref}, e
	}
	return source, err
}

const assetReferenceSQL = fileVersionCTE + `
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT va.status FROM selected v JOIN mirror.project_version_assets va
 ON va.project_id=$1 AND va.version_id=v.version_id AND va.md5ext=$3),
 (SELECT a.blob_id
 FROM selected v JOIN mirror.project_version_assets va
 ON va.project_id=$1 AND va.version_id=v.version_id AND va.md5ext=$3
 JOIN mirror.assets a ON a.md5ext=va.md5ext)`

func (s *Reader) GetVersionAsset(ctx context.Context, id int64, prefix, md5ext string, historyID int64) (FileReference, error) {
	v, err := s.snapshot(ctx, id, prefix, historyID)
	if err != nil {
		return FileReference{}, err
	}
	if v != nil {
		if v.Commit != "" {
			return v.file(md5ext)
		}
		if v.legacyMissing == nil {
			return FileReference{}, ErrHistorySnapshotUnavailable
		}
		prefix = v.Version
	}
	var exists bool
	var count int64
	var status *string
	var blob *int64
	if err := s.db.QueryRowContext(ctx, assetReferenceSQL, id, prefix, md5ext).Scan(&exists, &count, &status, &blob); err != nil {
		return FileReference{}, err
	}
	if err := versionLookupError(exists, count); err != nil {
		return FileReference{}, err
	}
	if status == nil {
		return FileReference{}, ErrAssetNotFound
	}
	switch v.legacyAssetStatus(md5ext, *status) {
	case "missing", "bad_hash", "lost":
		return FileReference{}, ErrAssetNotFound
	case "ok":
	default:
		return FileReference{}, ErrStorageUnavailable
	}
	if blob == nil {
		return FileReference{}, ErrArchivedObjectLost
	}
	return s.blob(ctx, *blob)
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

func (s *Reader) blob(ctx context.Context, id int64) (FileReference, error) {
	found, err := s.storage.Describe(ctx, []int64{id})
	if err != nil {
		return FileReference{}, err
	}
	b, ok := found[id]
	if !ok {
		return FileReference{}, ErrArchivedObjectLost
	}
	return FileReference{BlobID: id, ByteSize: b.Size, VerificationStatus: b.Status, HashAlgorithm: b.Algorithm, ContentHash: b.Digest}, nil
}
