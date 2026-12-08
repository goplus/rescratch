package read

import (
	"context"
	"encoding/json"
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
	Size                          int64
	AssetCount                    int
	UnknownFiles                  bool
	Missing                       []api.MissingAssetResponse
	AssetPaths                    []string
	Tree                          []archiveapi.RepositoryFile
	Files                         map[string]archiveapi.RepositoryFile
	States                        map[string]string
	MissingSizes                  map[string]int64
	Metadata                      *FileReference
}

const snapshotFields = fileVersionCTE + `, event AS (
 SELECT o.project_id,o.observation_id,o.commit_id,o.upstream_modified_at,o.missing_assets,o.files_complete,o.metadata_blob_id FROM mirror.version_history h JOIN mirror.observations o USING(project_id,observation_id)
 JOIN selected v ON v.project_id=h.project_id AND v.version_id=h.version_id WHERE h.history_id=$3
)
SELECT EXISTS(SELECT 1 FROM mirror.projects WHERE project_id=$1),(SELECT count(*) FROM matches),
 $3=0 OR EXISTS(SELECT 1 FROM event),
 (SELECT jsonb_build_object('repo',v.repo_id,'commit',c.commit_id,'tree',tree.files,
 'version',v.version_id,'format',v.format,'size',v.byte_size,'observed',v.first_seen_at,'assetCount',v.asset_count,
 'modified',CASE WHEN $3<>0 THEN e.upstream_modified_at ELSE (SELECT o.upstream_modified_at FROM mirror.observations o
 WHERE o.project_id=v.project_id AND o.version_id=v.version_id AND o.result='ok' ORDER BY o.observed_at DESC,o.observation_id DESC LIMIT 1) END,
 'unknownFiles',$3<>0 AND e.commit_id IS NULL AND e.missing_assets IS NULL AND e.files_complete IS NOT TRUE AND v.asset_count>0,
 'missing',CASE WHEN $3<>0 THEN e.missing_assets ELSE
 (SELECT coalesce(jsonb_agg(jsonb_build_object('md5ext',va.md5ext,'reason',va.status) ORDER BY va.md5ext),'[]')
 FROM mirror.project_version_assets va WHERE va.project_id=v.project_id AND va.version_id=v.version_id AND va.status<>'ok') END,
 'assetPaths',CASE WHEN e.commit_id IS NOT NULL AND e.missing_assets IS NULL THEN
 (SELECT jsonb_agg(va.md5ext ORDER BY va.md5ext) FROM mirror.project_version_assets va WHERE va.project_id=v.project_id AND va.version_id=v.version_id) END`

const snapshotFrom = ` FROM selected v LEFT JOIN event e ON true
 JOIN mirror.repository_commits c ON c.repo_id=v.repo_id AND c.commit_id=coalesce(e.commit_id,v.commit_id)
 CROSS JOIN LATERAL (SELECT c.files || coalesce((
   SELECT jsonb_agg(jsonb_build_object('path',va.md5ext,'sha256',r.sha256,'size',b.byte_size) ORDER BY va.md5ext)
   FROM mirror.project_version_assets va JOIN mirror.assets a USING(md5ext)
   JOIN mirror.repository_objects r ON r.repo_id=v.repo_id AND r.sha256=a.content_sha256
   JOIN mirror.blobs b ON b.blob_id=r.blob_id
   WHERE va.project_id=v.project_id AND va.version_id=v.version_id
     AND e.observation_id IS NOT NULL AND e.commit_id IS NULL
     AND (e.missing_assets IS NOT NULL OR e.files_complete)
     AND NOT c.files @> jsonb_build_array(jsonb_build_object('path',va.md5ext))
     AND NOT coalesce(e.missing_assets,'[]') @> jsonb_build_array(jsonb_build_object('md5ext',va.md5ext))
 ),'[]') AS files) tree`

// Read the fixed commit, observation facts and (for exports) its attachments in one read view.
func (s *Reader) snapshot(ctx context.Context, id int64, prefix string, history int64, export bool) (*versionSnapshot, error) {
	// Current legacy version details expose a known catalog size even for a missing asset.
	// This projection supplies display metadata only, never a downloadable reference.
	query := snapshotFields + `, 'missingSizes',CASE WHEN $3=0 AND c.operation_id LIKE 'legacy-backfill:%' THEN
 (SELECT jsonb_object_agg(va.md5ext,b.byte_size) FROM mirror.project_version_assets va
 JOIN mirror.assets a USING(md5ext) JOIN mirror.blobs b ON b.blob_id=a.blob_id
 WHERE va.project_id=v.project_id AND va.version_id=v.version_id AND va.status<>'ok') END)` + snapshotFrom + ")"
	if export {
		query = exportSnapshotSQL
	}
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
		return nil, ErrStorageUnavailable
	}
	var v versionSnapshot
	if err := json.Unmarshal(raw, &v); err != nil {
		return nil, err
	}
	v.Files = make(map[string]archiveapi.RepositoryFile, len(v.Tree))
	for _, f := range v.Tree {
		if f.Path != scratch.SourcePath(v.Format) && !scratch.ValidMD5Ext(f.Path) {
			return nil, ErrStorageUnavailable
		}
		v.Files[f.Path] = f
	}
	source, ok := v.Files[scratch.SourcePath(v.Format)]
	if ok && (source.SHA256 != v.Version || source.Size != v.Size) {
		return nil, ErrStorageUnavailable
	}
	// An old observation with no commit uses the version tree for byte identity.
	// Its recorded missing files still take precedence over later repairs.
	for _, missing := range v.Missing {
		delete(v.Files, missing.MD5Ext)
	}
	for _, name := range v.AssetPaths {
		if _, ok := v.Files[name]; !ok {
			v.Missing = append(v.Missing, api.MissingAssetResponse{MD5Ext: name, Reason: "missing"})
		}
	}
	return &v, nil
}

func (v *versionSnapshot) file(name string) (FileReference, error) {
	f, ok := v.Files[name]
	if !ok {
		if name == scratch.SourcePath(v.Format) {
			return FileReference{}, ErrArchivedObjectLost
		}
		return FileReference{}, ErrAssetNotFound
	}
	return FileReference{RepoID: v.Repo, CommitID: v.Commit, Path: name, ByteSize: f.Size, VerificationStatus: "verified", SHA256: f.SHA256}, nil
}

func (v *versionSnapshot) export(id int64) pack.Plan {
	m := api.ExportManifest{LayoutVersion: 1, ProjectID: id, VersionID: v.Version, Format: v.Format, FirstObservedAt: v.Observed, Assets: []string{}, MissingAssets: v.Missing}
	files := make([]pack.File, 0, len(v.Files)+1)
	for _, f := range v.Files {
		file := pack.File{Path: f.Path, RepoID: v.Repo, ByteSize: f.Size, VerificationStatus: v.States[f.SHA256], SHA256: f.SHA256, HashAlgorithm: "sha256", ContentHash: f.SHA256}
		if f.Path != scratch.SourcePath(v.Format) {
			file.HashAlgorithm, file.ContentHash = "md5", f.Path[:32]
			m.Assets = append(m.Assets, f.Path)
		}
		files = append(files, file)
	}
	for _, missing := range m.MissingAssets {
		m.Assets = append(m.Assets, missing.MD5Ext)
	}

	if v.Metadata != nil {
		files = append(files, pack.File{Path: "source/project.json", RepoID: v.Repo, SHA256: v.Metadata.SHA256, HashAlgorithm: "sha256", ContentHash: v.Metadata.SHA256, ByteSize: v.Metadata.ByteSize, VerificationStatus: v.Metadata.VerificationStatus})
	}
	return pack.Plan{Manifest: m, Files: files}
}

func (v *versionSnapshot) detail(id, historyID int64) api.ProjectVersionDetailResponse {
	_, hasSource := v.Files[scratch.SourcePath(v.Format)]
	detail := api.ProjectVersionDetailResponse{ProjectID: id, Version: api.ProjectVersionResponse{VersionID: v.Version, Format: v.Format, ByteSize: v.Size, FirstObservedAt: v.Observed, SourceModifiedAt: v.Modified, Complete: hasSource && len(v.Missing) == 0, MissingAssetCount: int32(len(v.Missing))}, MissingAssets: append([]api.MissingAssetResponse{}, v.Missing...), Assets: []api.VersionAssetResponse{}}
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
		asset := api.VersionAssetResponse{MD5Ext: miss.MD5Ext, Status: miss.Reason}
		if size, ok := v.MissingSizes[miss.MD5Ext]; ok {
			asset.ByteSize = &size
		}
		detail.Assets = append(detail.Assets, asset)
	}
	sort.Slice(detail.Assets, func(i, j int) bool { return detail.Assets[i].MD5Ext < detail.Assets[j].MD5Ext })
	detail.Version.AssetCount = int32(len(detail.Assets))
	return detail
}
