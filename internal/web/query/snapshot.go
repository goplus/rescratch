package query

import (
	"fmt"
	"sort"
	"time"

	archiveapi "github.com/goplus/rescratch/api/archive"
	api "github.com/goplus/rescratch/api/web"
	"github.com/goplus/rescratch/internal/source/scratch"
	pack "github.com/goplus/rescratch/internal/web/export"
)

type versionSnapshot struct {
	Source          []byte
	Pending         map[string]bool
	Version, Format string
	Observed        time.Time
	Size            int64
	Missing         []api.MissingAssetResponse
	Files           map[string]archiveapi.RepositoryFile
}

func (v *versionSnapshot) export(id int64) pack.Plan {
	m := api.ExportManifest{LayoutVersion: 1, ProjectID: id, VersionID: v.Version, Format: v.Format, FirstObservedAt: v.Observed, Assets: []string{}, MissingAssets: v.Missing}
	files := make([]pack.File, 0, len(v.Files)+1)
	for _, f := range v.Files {
		file := pack.File{Path: f.Path, ByteSize: f.Size, VerificationStatus: "verified", SHA256: f.SHA256, HashAlgorithm: "sha256", ContentHash: f.SHA256}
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
	_, hasSource := v.Files[scratch.SourcePath(v.Format)]
	detail := api.ProjectVersionDetailResponse{ProjectID: id, Version: api.ProjectVersionResponse{VersionID: v.Version, Format: v.Format, ByteSize: v.Size, FirstObservedAt: v.Observed, OnDemand: len(v.Pending) > 0, Complete: hasSource && len(v.Pending) == 0 && len(v.Missing) == 0, MissingAssetCount: int32(len(v.Missing))}, MissingAssets: append([]api.MissingAssetResponse{}, v.Missing...), Assets: []api.VersionAssetResponse{}}
	for _, file := range v.Files {
		if file.Path == scratch.SourcePath(v.Format) {
			continue
		}
		path := fmt.Sprintf("/api/v1/projects/%d/versions/%s/assets/%s", id, v.Version, file.Path)
		if historyID != 0 {
			path += fmt.Sprintf("?historyId=%d", historyID)
		}
		asset := api.VersionAssetResponse{MD5Ext: file.Path, Status: "ok", ByteSize: new(file.Size), ContentType: scratch.AssetContentType(file.Path), DownloadPath: path}
		if v.Pending[file.Path] {
			asset.Status = "on_demand"
			asset.ByteSize = nil
		}
		detail.Assets = append(detail.Assets, asset)
	}
	for _, miss := range v.Missing {
		asset := api.VersionAssetResponse{MD5Ext: miss.MD5Ext, Status: miss.Reason}
		detail.Assets = append(detail.Assets, asset)
	}
	sort.Slice(detail.Assets, func(i, j int) bool { return detail.Assets[i].MD5Ext < detail.Assets[j].MD5Ext })
	detail.Version.AssetCount = int32(len(detail.Assets))
	return detail
}
