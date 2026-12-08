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

// Without historyId, a download only needs the version and its indexed snapshot entry.
// In particular it must not depend on observation or export metadata.
const sourceReferenceSQL = fileVersionCTE + `
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 (SELECT jsonb_build_object('versionId',v.version_id,'format',v.format,'byteSize',v.byte_size,
 'file',jsonb_build_object('repo',v.repo_id,'commit',v.commit_id,'sha256',r.sha256,'byteSize',b.byte_size,'verificationStatus',b.verification_status))
 FROM selected v LEFT JOIN mirror.commit_file_paths f ON f.repo_id=v.repo_id AND f.commit_id=v.commit_id
 AND f.sha256=v.version_id AND f.size=v.byte_size AND f.path=CASE v.format
 WHEN 'scratch3_json' THEN 'project.json' WHEN 'scratch2_json' THEN 'project.json'
 WHEN 'scratch1_binary' THEN 'project.sb' WHEN 'sb2_zip' THEN 'project.sb2' ELSE 'project.bin' END
 LEFT JOIN mirror.repository_objects r ON r.repo_id=v.repo_id AND r.sha256=f.sha256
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
 FROM selected v JOIN mirror.commit_file_paths f USING(repo_id,commit_id)
 LEFT JOIN mirror.repository_objects r ON r.repo_id=v.repo_id AND r.sha256=f.sha256
 LEFT JOIN mirror.blobs b USING(blob_id) WHERE f.path=$3)`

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

// FileStatus rechecks the resolved object's verification state before a 304.
func (s *Reader) FileStatus(ctx context.Context, repoID, sha256 string) (string, error) {
	var status string
	err := s.db.QueryRowContext(ctx, `SELECT b.verification_status FROM mirror.repository_objects r
 JOIN mirror.blobs b USING(blob_id) WHERE r.repo_id=$1 AND r.sha256=$2`, repoID, sha256).Scan(&status)
	return status, err
}
