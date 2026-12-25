package web

import (
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
)

// VersionHistoryItemResponse 表示一次内容切换，回到旧内容仍保留独立事件。
type VersionHistoryItemResponse struct {
	HistoryID         int64      `json:"historyId"`
	VersionID         string     `json:"versionId"`
	PreviousVersionID string     `json:"previousVersionId,omitempty"`
	ObservedAt        time.Time  `json:"observedAt"`
	SourceModifiedAt  *time.Time `json:"sourceModifiedAt,omitempty"`
	Reason            string     `json:"reason"`
	ObservedComplete  *bool      `json:"observedComplete"`
}

// ListProjectVersionsResponse 按观察时间、触发观察 ID 倒序分页，HistoryID 仅标识事件。
type ListProjectVersionsResponse struct {
	Items      []VersionHistoryItemResponse `json:"items"`
	Limit      int                          `json:"limit"`
	NextMarker string                       `json:"nextMarker,omitempty"`
}

// ResolveRevisionResponse 将客户端版本引用解析为确定的历史事件与源码。
type ResolveRevisionResponse struct {
	ProjectID  int64     `json:"projectId"`
	HistoryID  int64     `json:"historyId"`
	VersionID  string    `json:"versionId"`
	ObservedAt time.Time `json:"observedAt"`
}

// HistoricalAttributesResponse 是事件时间点有效的属性，不回退到当前属性。
type HistoricalAttributesResponse struct {
	Title         *string `json:"title,omitempty"`
	Description   *string `json:"description,omitempty"`
	Instructions  *string `json:"instructions,omitempty"`
	ThumbnailPath string  `json:"thumbnailPath,omitempty"`
}

// MissingAssetResponse 记录缺件身份和 missing、bad_hash、lost 原因。
type MissingAssetResponse = executorapi.MissingAsset

// ProjectHistoryDetailResponse 保留事件所属轮次的缺件，不随后续补件变化。
type ProjectHistoryDetailResponse struct {
	ProjectID     int64                         `json:"projectId"`
	Event         VersionHistoryItemResponse    `json:"event"`
	RunID         *string                       `json:"runId"`
	Attributes    *HistoricalAttributesResponse `json:"attributes,omitempty"`
	Metrics       *ProjectMetricsResponse       `json:"metrics,omitempty"`
	MissingAssets []MissingAssetResponse        `json:"missingAssets"`
}

// VersionAssetResponse 的下载地址仅指向本 API，未知大小不填零。
type VersionAssetResponse struct {
	MD5Ext       string `json:"md5ext"`
	ByteSize     *int64 `json:"byteSize,omitempty"`
	ContentType  string `json:"contentType,omitempty"`
	Status       string `json:"status"`
	DownloadPath string `json:"downloadPath,omitempty"`
}

// ProjectVersionDetailResponse 描述同一次读视图固定的源码与素材清单。
type ProjectVersionDetailResponse struct {
	ProjectID     int64                  `json:"projectId"`
	Version       ProjectVersionResponse `json:"version"`
	MissingAssets []MissingAssetResponse `json:"missingAssets"`
	Assets        []VersionAssetResponse `json:"assets"`
}
