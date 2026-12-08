package query

import (
	"context"
	"encoding/json"

	"github.com/goplus/rescratch/internal/source/scratch"
)

// The exact hash uses the primary key. Two rows suffice to detect an ambiguous prefix.
const fileVersionCTE = `WITH matches AS (
 SELECT project_id,version_id,format,byte_size,repo_id,commit_id,first_seen_at,asset_count,missing_asset_count,complete
 FROM mirror.project_versions WHERE project_id=$1 AND (version_id=$2 OR (length($2)<64 AND left(version_id,length($2))=$2))
 ORDER BY version_id LIMIT 2), selected AS (SELECT * FROM matches LIMIT 1)
`

// Without historyId, a download only needs the version and its repository mapping.
// In particular it must not depend on observation or export metadata.
const sourceReferenceSQL = fileVersionCTE + `
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT jsonb_build_object('versionId',v.version_id,'format',v.format,'byteSize',v.byte_size,
 'file',jsonb_build_object('repo',v.repo_id,'commit',v.commit_id,'sha256',r.sha256,'byteSize',b.byte_size,'verificationStatus',b.verification_status))
 FROM selected v LEFT JOIN mirror.repository_objects r ON r.repo_id=v.repo_id AND r.sha256=v.version_id
 LEFT JOIN mirror.blobs b USING(blob_id))`

func (s *Reader) GetVersionSource(ctx context.Context, id int64, prefix string, historyID int64) (SourceReference, error) {
	if historyID != 0 {
		v, err := s.snapshot(ctx, id, prefix, historyID, false)
		if err != nil {
			return SourceReference{}, err
		}
		ref, err := v.file(scratch.SourcePath(v.Format))
		if err != nil {
			return SourceReference{}, err
		}
		return SourceReference{VersionID: v.Version, Format: v.Format, ByteSize: v.Size, File: &ref}, nil
	}
	var source SourceReference
	if err := s.versionFile(ctx, sourceReferenceSQL, &source, id, prefix); err != nil {
		return source, err
	}
	if source.File == nil || source.File.SHA256 == "" {
		return SourceReference{}, ErrArchivedObjectLost
	}
	source.File.Path = scratch.SourcePath(source.Format)
	return source, nil
}

const assetReferenceSQL = fileVersionCTE + `
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT jsonb_build_object('repo',v.repo_id,'commit',v.commit_id,'path',$3::text,'sha256',r.sha256,
 'byteSize',b.byte_size,'verificationStatus',b.verification_status)
 FROM selected v JOIN mirror.repository_commits c USING(repo_id,commit_id)
 CROSS JOIN LATERAL jsonb_array_elements(c.files) f
 LEFT JOIN mirror.repository_objects r ON r.repo_id=v.repo_id AND r.sha256=f->>'sha256'
 LEFT JOIN mirror.blobs b USING(blob_id) WHERE f->>'path'=$3)`

func (s *Reader) GetVersionAsset(ctx context.Context, id int64, prefix, name string, historyID int64) (FileReference, error) {
	if historyID != 0 {
		v, err := s.snapshot(ctx, id, prefix, historyID, false)
		if err != nil {
			return FileReference{}, err
		}
		if v.UnknownFiles {
			return FileReference{}, ErrHistorySnapshotUnavailable
		}
		return v.file(name)
	}
	var ref *FileReference
	if err := s.versionFile(ctx, assetReferenceSQL, &ref, id, prefix, name); err != nil {
		return FileReference{}, err
	}
	if ref == nil {
		return FileReference{}, ErrAssetNotFound
	}
	if ref.SHA256 == "" {
		return FileReference{}, ErrArchivedObjectLost
	}
	return *ref, nil
}

func (s *Reader) versionFile(ctx context.Context, query string, target any, args ...any) error {
	var exists bool
	var count int64
	var raw []byte
	if err := s.db.QueryRowContext(ctx, query, args...).Scan(&exists, &count, &raw); err != nil {
		return err
	}
	if err := versionLookupError(exists, count); err != nil {
		return err
	}
	if raw == nil {
		return nil
	}
	return json.Unmarshal(raw, target)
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

// FileStatus 只读取固定提交中某路径对应对象的校验状态，不打开正文。
// 条件请求用它确认对象仍可复用后再返回 304。
func (s *Reader) FileStatus(ctx context.Context, repoID, commitID, filename string) (string, error) {
	var status string
	err := s.db.QueryRowContext(ctx, `
SELECT coalesce(blob.verification_status,'')
FROM mirror.repository_commits AS commit
CROSS JOIN LATERAL jsonb_array_elements(commit.files) AS file
LEFT JOIN mirror.repository_objects AS object
  ON object.repo_id = commit.repo_id AND object.sha256 = file->>'sha256'
LEFT JOIN mirror.blobs AS blob ON blob.blob_id = object.blob_id
WHERE commit.repo_id = $1 AND commit.commit_id = $2 AND file->>'path' = $3`,
		repoID, commitID, filename).Scan(&status)
	return status, err
}
