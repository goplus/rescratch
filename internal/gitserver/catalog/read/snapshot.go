package read

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
	pack "github.com/goplus/rescratch/internal/archive/export"
	"github.com/goplus/rescratch/internal/source/scratch"
)

type versionSnapshot struct {
	Repo, Commit, Version, Format string
	Observed                      time.Time
	Modified                      *time.Time
	Size, SourceBlobID            int64
	Missing                       []api.MissingAssetResponse
	AssetPaths                    []string
	MetadataID                    *int64
	Files                         map[string]archiveapi.RepositoryFile
	legacyMissing                 map[string]string
}

// The version URL selects the best archive at request time. A history ID
// selects the facts of one observation, including those recorded before commits.
func (s *Reader) snapshot(ctx context.Context, id int64, prefix string, history int64) (*versionSnapshot, error) {
	if history == 0 {
		// Legacy file lookups need neither an observation nor the asset manifest:
		// the main query also reads raw_metadata_snapshots, which older schemas lack.
		var mapped bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.project_versions WHERE project_id=$1 AND left(version_id,length($2))=$2 AND commit_id IS NOT NULL)`, id, prefix).Scan(&mapped); err != nil {
			return nil, err
		}
		if !mapped {
			return nil, nil
		}
	}
	const query = fileVersionCTE + ` , event AS (
 SELECT o.project_id,o.observation_id,o.repo_id,o.commit_id,o.missing_assets,o.files_complete,o.metadata_blob_id,o.upstream_modified_at
 FROM mirror.version_history h JOIN mirror.observations o USING(observation_id,project_id)
 JOIN selected v ON v.project_id=h.project_id AND v.version_id=h.version_id WHERE h.history_id=$3
 )
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 $3=0 OR EXISTS(SELECT 1 FROM event),
 (SELECT jsonb_build_object('repo',CASE WHEN $3=0 THEN v.repo_id ELSE e.repo_id END,
 'commit',CASE WHEN $3=0 THEN v.commit_id ELSE e.commit_id END,
 'version',v.version_id,'format',v.format,'size',v.byte_size,'observed',v.first_seen_at,'sourceBlobId',v.project_blob_id,
 'modified',CASE WHEN $3<>0 THEN e.upstream_modified_at ELSE (SELECT o.upstream_modified_at FROM mirror.observations o WHERE o.project_id=v.project_id AND o.version_id=v.version_id AND o.result='ok' ORDER BY o.observed_at DESC,o.observation_id DESC LIMIT 1) END,
 'missing',CASE WHEN $3<>0 THEN coalesce(e.missing_assets,CASE
 WHEN e.commit_id IS NULL AND (e.files_complete OR v.asset_count=0) THEN '[]'::jsonb END) ELSE
 (SELECT coalesce(jsonb_agg(jsonb_build_object('md5ext',va.md5ext,'reason',va.status) ORDER BY va.md5ext),'[]')
 FROM mirror.project_version_assets va WHERE va.project_id=v.project_id AND va.version_id=v.version_id AND va.status<>'ok') END,
 'assetPaths',CASE WHEN e.commit_id IS NOT NULL AND e.missing_assets IS NULL THEN
 (SELECT jsonb_agg(va.md5ext ORDER BY va.md5ext) FROM mirror.project_version_assets va
 WHERE va.project_id=v.project_id AND va.version_id=v.version_id) END,
 'metadataId',CASE WHEN $3<>0 THEN coalesce(e.metadata_blob_id,(SELECT rm.blob_id FROM mirror.raw_metadata_snapshots rm
 WHERE rm.project_id=e.project_id AND rm.source_observation_id=e.observation_id)) ELSE (` + versionFirstMetadata + `) END)
 FROM selected v LEFT JOIN event e ON true WHERE $3<>0 OR v.commit_id IS NOT NULL)`
	var exists, event bool
	var count int64
	var raw []byte
	if err := s.db.QueryRowContext(ctx, query, id, prefix, history).Scan(&exists, &count, &event, &raw); err != nil {
		return nil, err
	}
	if err := versionLookupError(exists, count); err != nil {
		return nil, err
	}
	if !event {
		return nil, ErrHistoryNotFound
	}
	// A version URL without a commit uses the legacy readers directly.
	if raw == nil {
		return nil, nil
	}
	var v versionSnapshot
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	if v.Commit == "" {
		// nil means the observation did not record which assets were available.
		if v.Missing != nil {
			v.legacyMissing = make(map[string]string, len(v.Missing))
			for _, asset := range v.Missing {
				v.legacyMissing[asset.MD5Ext] = asset.Reason
			}
		}
		return &v, nil
	}
	if s.storage == nil {
		return nil, ErrStorageUnavailable
	}
	files, err := s.storage.ListFiles(ctx, v.Repo, v.Commit)
	if err != nil {
		return nil, err
	}
	v.Files = make(map[string]archiveapi.RepositoryFile, len(files))
	for _, f := range files {
		if f.Path != scratch.SourcePath(v.Format) && !scratch.ValidMD5Ext(f.Path) {
			return nil, ErrStorageUnavailable
		}
		v.Files[f.Path] = f
	}
	source, ok := v.Files[scratch.SourcePath(v.Format)]
	if !ok || source.SHA256 != v.Version || source.Size != v.Size {
		return nil, errors.New("invalid archived source")
	}
	// 没有旧采集结果时，用固定提交核对引用素材，不套用当前版本的可用状态。
	for _, name := range v.AssetPaths {
		if _, found := v.Files[name]; !found {
			v.Missing = append(v.Missing, api.MissingAssetResponse{MD5Ext: name, Reason: "missing"})
		}
	}
	return &v, nil
}

func (v *versionSnapshot) legacyAssetStatus(name, current string) string {
	if v == nil {
		return current
	}
	if reason, missing := v.legacyMissing[name]; missing {
		return reason
	}
	return "ok"
}

func (v *versionSnapshot) file(name string) (FileReference, error) {
	f, ok := v.Files[name]
	if !ok {
		return FileReference{}, ErrAssetNotFound
	}
	return FileReference{RepoID: v.Repo, CommitID: v.Commit, Path: name, ByteSize: f.Size, VerificationStatus: "verified", HashAlgorithm: "sha256", ContentHash: f.SHA256}, nil
}

func (v *versionSnapshot) export(id int64) pack.Plan {
	m := api.ExportManifest{LayoutVersion: 1, ProjectID: id, VersionID: v.Version, Format: v.Format, FirstObservedAt: v.Observed, Assets: []string{}, MissingAssets: v.Missing}
	files := make([]pack.File, 0, len(v.Files)+1)
	for _, f := range v.Files {
		file := pack.File{Path: f.Path, RepoID: v.Repo, CommitID: v.Commit, ByteSize: f.Size, VerificationStatus: "verified", HashAlgorithm: "sha256", ContentHash: f.SHA256}
		if f.Path != scratch.SourcePath(v.Format) {
			file.HashAlgorithm, file.ContentHash = "md5", f.Path[:32]
			m.Assets = append(m.Assets, f.Path)
		}
		files = append(files, file)
	}
	for _, missing := range m.MissingAssets {
		m.Assets = append(m.Assets, missing.MD5Ext)
	}

	return pack.Plan{Manifest: m, Files: files}
}

func (v *versionSnapshot) detail(id, historyID int64) api.ProjectVersionDetailResponse {
	detail := api.ProjectVersionDetailResponse{ProjectID: id, Version: api.ProjectVersionResponse{VersionID: v.Version, Format: v.Format, ByteSize: v.Size, FirstObservedAt: v.Observed, SourceModifiedAt: v.Modified, Complete: len(v.Missing) == 0, MissingAssetCount: int32(len(v.Missing))}, MissingAssets: append([]api.MissingAssetResponse{}, v.Missing...), Assets: []api.VersionAssetResponse{}}
	for _, file := range v.Files {
		if file.Path == scratch.SourcePath(v.Format) {
			continue
		}
		path := fmt.Sprintf("/api/v1/projects/%d/versions/%s/assets/%s", id, v.Version, file.Path)
		if historyID != 0 {
			path += fmt.Sprintf("?historyId=%d", historyID)
		}
		detail.Assets = append(detail.Assets, api.VersionAssetResponse{MD5Ext: file.Path, Status: "ok", ByteSize: new(file.Size), ContentType: scratch.AssetContentType(file.Path), DownloadPath: path})
	}
	for _, miss := range v.Missing {
		detail.Assets = append(detail.Assets, api.VersionAssetResponse{MD5Ext: miss.MD5Ext, Status: miss.Reason})
	}
	sort.Slice(detail.Assets, func(i, j int) bool { return detail.Assets[i].MD5Ext < detail.Assets[j].MD5Ext })
	detail.Version.AssetCount = int32(len(detail.Assets))
	return detail
}
