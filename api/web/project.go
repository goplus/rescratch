// Package web 定义 Web/CLI 使用的 HTTP DTO，不包含数据库或对象存储内部字段。
package web

import "time"

// APIErrorResponse 是统一错误响应；RequestID 同时出现在 X-Request-ID 响应头。
type APIErrorResponse struct {
	Code      string            `json:"code"`
	Message   string            `json:"message"`
	RequestID string            `json:"requestId"`
	Details   map[string]string `json:"details,omitempty"`
}

// ProjectVersionResponse 是当前去重源码版本摘要。
type ProjectVersionResponse struct {
	OnDemand          bool       `json:"onDemand,omitempty"`
	VersionID         string     `json:"versionId"`
	Format            string     `json:"format"`
	ByteSize          int64      `json:"byteSize"`
	FirstObservedAt   time.Time  `json:"firstObservedAt"`
	SourceModifiedAt  *time.Time `json:"sourceModifiedAt,omitempty"`
	AssetCount        int32      `json:"assetCount"`
	MissingAssetCount int32      `json:"missingAssetCount"`
	Complete          bool       `json:"complete"`
}

// ProjectMetricsResponse 省略未知指标，真实 0 使用非空指针返回。
type ProjectMetricsResponse struct {
	ObservedAt time.Time `json:"observedAt"`
	Views      *int64    `json:"views,omitempty"`
	Loves      *int64    `json:"loves,omitempty"`
	Favorites  *int64    `json:"favorites,omitempty"`
	Remixes    *int64    `json:"remixes,omitempty"`
	Comments   *int64    `json:"comments,omitempty"`
}

// ProjectResponse 只包含消费协议允许公开的项目当前态。
type ProjectResponse struct {
	ProjectID        int64                   `json:"projectId"`
	Title            *string                 `json:"title,omitempty"`
	Description      *string                 `json:"description,omitempty"`
	Instructions     *string                 `json:"instructions,omitempty"`
	AuthorUsername   *string                 `json:"authorUsername,omitempty"`
	AuthorID         *int64                  `json:"authorId,omitempty"`
	AuthorAvatarPath string                  `json:"authorAvatarPath,omitempty"`
	RemixParentID    *int64                  `json:"remixParentId,omitempty"`
	RemixRootID      *int64                  `json:"remixRootId,omitempty"`
	CreatedAt        *time.Time              `json:"createdAt,omitempty"`
	SharedAt         *time.Time              `json:"sharedAt,omitempty"`
	FirstSeenAt      *time.Time              `json:"firstSeenAt,omitempty"`
	LastObservedAt   *time.Time              `json:"lastObservedAt,omitempty"`
	Status           string                  `json:"status"`
	ThumbnailPath    string                  `json:"thumbnailPath,omitempty"`
	CurrentVersion   *ProjectVersionResponse `json:"currentVersion,omitempty"`
	Metrics          *ProjectMetricsResponse `json:"metrics,omitempty"`
}

// ProjectListItemResponse 是列表投影；VersionCount 按不同源码内容计数。
type ProjectListItemResponse struct {
	Metrics          *ProjectMetricsResponse `json:"metrics,omitempty"`
	ProjectID        int64                   `json:"projectId"`
	Title            *string                 `json:"title,omitempty"`
	AuthorUsername   *string                 `json:"authorUsername,omitempty"`
	AuthorID         *int64                  `json:"authorId,omitempty"`
	AuthorAvatarPath string                  `json:"authorAvatarPath,omitempty"`
	Status           string                  `json:"status"`
	ThumbnailPath    string                  `json:"thumbnailPath,omitempty"`
	CurrentVersion   *ProjectVersionResponse `json:"currentVersion,omitempty"`
	VersionCount     int64                   `json:"versionCount"`
	LastObservedAt   *time.Time              `json:"lastObservedAt,omitempty"`
}

// ListProjectsResponse 的 Items 始终是数组，未找到下一页时省略 NextMarker。
type ListProjectsResponse struct {
	Items      []ProjectListItemResponse `json:"items"`
	Limit      int                       `json:"limit"`
	NextMarker string                    `json:"nextMarker,omitempty"`
}
