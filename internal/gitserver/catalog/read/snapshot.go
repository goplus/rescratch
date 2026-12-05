package read

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"

	api "github.com/goplus/rescratch/api/web"
	pack "github.com/goplus/rescratch/internal/export"
	"github.com/goplus/rescratch/internal/source/scratch"
	"github.com/goplus/rescratch/model"
)

type versionSnapshot struct {
	Repo, Commit, Version, Format string
	Observed                      time.Time
	Modified                      *time.Time
	Size                          int64
	Missing                       []api.MissingAssetResponse
	MetadataID                    *int64
	Metadata                      *pack.File
	Files                         map[string]model.RepositoryFile
}

// The version URL selects the best archived snapshot at request time. A history ID
// instead selects the immutable commit and missing-file facts of that observation.
func (s *Reader) snapshot(ctx context.Context, id int64, prefix string, history int64) (*versionSnapshot, error) {
	if history == 0 {
		// Legacy file lookups need neither an observation nor the asset manifest.
		var mapped bool
		if err := s.db.QueryRowContext(ctx, `SELECT EXISTS(SELECT 1 FROM mirror.project_versions WHERE project_id=$1 AND left(version_id,length($2))=$2 AND commit_id IS NOT NULL)`, id, prefix).Scan(&mapped); err != nil {
			return nil, err
		}
		if !mapped {
			return nil, nil
		}
	}
	const query = fileVersionCTE + ` , event AS (
 SELECT o.project_id,o.repo_id,o.commit_id,o.missing_assets,o.metadata_blob_id,o.upstream_modified_at FROM mirror.version_history h JOIN mirror.observations o USING(observation_id,project_id)
 JOIN selected v ON v.project_id=h.project_id AND v.version_id=h.version_id WHERE h.history_id=$3
 )
 SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 $3=0 OR EXISTS(SELECT 1 FROM event),
 (SELECT jsonb_build_object('repo',CASE WHEN $3=0 THEN v.repo_id ELSE e.repo_id END,
 'commit',CASE WHEN $3=0 THEN v.commit_id ELSE e.commit_id END,
 'version',v.version_id,'format',v.format,'size',v.byte_size,'observed',v.first_seen_at,
 'modified',CASE WHEN $3<>0 THEN e.upstream_modified_at ELSE (SELECT o.upstream_modified_at FROM mirror.observations o WHERE o.project_id=v.project_id AND o.version_id=v.version_id AND o.result='ok' ORDER BY o.observed_at DESC,o.observation_id DESC LIMIT 1) END,
 'missing',CASE WHEN $3<>0 THEN e.missing_assets ELSE
 (SELECT coalesce(jsonb_agg(jsonb_build_object('md5ext',va.md5ext,'reason',va.status) ORDER BY va.md5ext),'[]')
 FROM mirror.project_version_assets va WHERE va.project_id=v.project_id AND va.version_id=v.version_id AND va.status<>'ok') END,
 'metadataId',CASE WHEN $3<>0 THEN e.metadata_blob_id ELSE
 (SELECT o.metadata_blob_id FROM mirror.observations o WHERE o.project_id=v.project_id AND o.version_id=v.version_id AND o.commit_id=v.commit_id AND o.result='ok' ORDER BY o.observed_at,o.observation_id LIMIT 1) END)
 FROM selected v LEFT JOIN event e ON true WHERE (CASE WHEN $3=0 THEN v.commit_id ELSE e.commit_id END) IS NOT NULL)`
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
	if raw == nil {
		return nil, nil
	} // A version created before repository snapshots existed.
	var v versionSnapshot
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	if s.storage == nil {
		return nil, ErrStorageUnavailable
	}
	if v.MetadataID != nil {
		found, err := s.storage.Describe(ctx, []int64{*v.MetadataID})
		if err != nil {
			return nil, err
		}
		info, ok := found[*v.MetadataID]
		if !ok {
			return nil, ErrArchivedObjectLost
		}
		meta := exportFile(info)
		v.Metadata = &meta
	}
	files, err := s.storage.ListFiles(ctx, v.Repo, v.Commit)
	if err != nil {
		return nil, err
	}
	v.Files = make(map[string]model.RepositoryFile, len(files))
	for _, f := range files {
		if f.Path != pack.SourcePath(v.Format) && !scratch.ValidMD5Ext(f.Path) {
			return nil, ErrStorageUnavailable
		}
		v.Files[f.Path] = f
	}
	source, ok := v.Files[pack.SourcePath(v.Format)]
	if !ok || source.SHA256 != v.Version || source.Size != v.Size {
		return nil, errors.New("invalid archived source")
	}
	return &v, nil
}

func (v *versionSnapshot) file(name string) (FileReference, error) {
	f, ok := v.Files[name]
	if !ok {
		return FileReference{}, ErrAssetNotFound
	}
	return FileReference{RepoID: v.Repo, CommitID: v.Commit, Path: name, ByteSize: f.Size, VerificationStatus: "verified", SHA256: f.SHA256}, nil
}

func (v *versionSnapshot) export(id int64) pack.Plan {
	m := api.ExportManifest{LayoutVersion: 1, ProjectID: id, VersionID: v.Version, Format: v.Format, FirstObservedAt: v.Observed, Assets: []string{}, MissingAssets: v.Missing}
	files := make([]pack.File, 0, len(v.Files)+1)
	for _, f := range v.Files {
		file := pack.File{Path: f.Path, RepoID: v.Repo, CommitID: v.Commit, ByteSize: f.Size, VerificationStatus: "verified", HashAlgorithm: "sha256", ContentHash: f.SHA256}
		if f.Path != pack.SourcePath(v.Format) {
			file.HashAlgorithm, file.ContentHash = "md5", f.Path[:32]
			m.Assets = append(m.Assets, f.Path)
		}
		files = append(files, file)
	}
	for _, missing := range m.MissingAssets {
		m.Assets = append(m.Assets, missing.MD5Ext)
	}
	if v.Metadata != nil {
		metadata := *v.Metadata
		metadata.Path = "source/project.json"
		files = append(files, metadata)
	}
	return pack.Plan{Manifest: m, Files: files}
}

func (v *versionSnapshot) detail(id, historyID int64) api.ProjectVersionDetailResponse {
	detail := api.ProjectVersionDetailResponse{ProjectID: id, Version: api.ProjectVersionResponse{VersionID: v.Version, Format: v.Format, ByteSize: v.Size, FirstObservedAt: v.Observed, SourceModifiedAt: v.Modified, Complete: len(v.Missing) == 0, MissingAssetCount: int32(len(v.Missing))}, MissingAssets: append([]api.MissingAssetResponse{}, v.Missing...), Assets: []api.VersionAssetResponse{}}
	for _, file := range v.Files {
		if file.Path == pack.SourcePath(v.Format) {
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
