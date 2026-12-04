package web

import "time"

// ExportManifest 是 layoutVersion=1 的 source/version.json 内容。
type ExportManifest struct {
	LayoutVersion   int                    `json:"layoutVersion"`
	ProjectID       int64                  `json:"projectId"`
	VersionID       string                 `json:"versionId"`
	Format          string                 `json:"format"`
	FirstObservedAt time.Time              `json:"firstObservedAt"`
	Assets          []string               `json:"assets"`
	MissingAssets   []MissingAssetResponse `json:"missingAssets"`
}
