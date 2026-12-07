package archive

import (
	"encoding/json"
	"time"
)

// Version 对应 project_versions，复合主键为 ProjectID、VersionID。
// 源码内容身份不可变；Complete 等完整性字段可因素材补齐或丢失而变化。
type Version struct {
	RepoID            *string
	CommitID          *string
	ProjectID         int64         // 所属项目 ID。
	VersionID         string        // 原始项目文件字节的 SHA-256。
	Format            ProjectFormat // 原始文件格式。
	ByteSize          int64         // 原始项目文件字节数。
	ProjectBlobID     int64         // 项目文件对应的 blob。
	FirstSeenAt       time.Time     // 首次观察到本内容的时间。
	AssetCount        int32         // 引用的不同素材数量。
	MissingAssetCount int32         // 当前缺失或损坏的素材数。
	Complete          bool          // 当前是否可完整导出。
	IncompleteReason  *string       // 当前不完整原因摘要。
}

// ProjectVersionAsset 对应 project_version_assets，是版本与素材的多对多关联。
// ProjectID、VersionID、MD5Ext 为复合主键，前两者共同引用 ProjectVersion。
type ProjectVersionAsset struct {
	ProjectID     int64              // 所属项目 ID。
	VersionID     string             // 源码内容版本。
	MD5Ext        string             // 关联的上游素材名。
	Status        VersionAssetStatus // 本版本引用的当前状态。
	FirstSeenAt   time.Time          // 首次观察到引用的时间。
	LastCheckedAt *time.Time         // 最近验证时间。
}

// ObservationCollectionStatus 表示本次观察记录的采集终态。
type ObservationCollectionStatus string

const (
	ObservationCollectionComplete     ObservationCollectionStatus = "complete"
	ObservationCollectionPartial      ObservationCollectionStatus = "partial"
	ObservationCollectionInaccessible ObservationCollectionStatus = "inaccessible"
	ObservationCollectionFailed       ObservationCollectionStatus = "failed"
)

// Observation 由 Git Server 写入；可选 RunID 是采集服务的外部引用。
// 同一发布方重放相同发布 ID 只对应一次观察。
type Observation struct {
	PublisherID        *string
	PublicationID      *string
	FilesComplete      *bool
	CollectionStatus   *ObservationCollectionStatus // 旧观察可能没有记录采集终态。
	MissingAssets      *[]MissingAsset              // NULL 表示未记录，空数组表示已确认无缺件。
	Attributes         json.RawMessage
	Metrics            json.RawMessage
	ThumbnailBlobID    *int64
	RepoID             *string
	CommitID           *string
	ObservationID      int64             // 内部观察 ID，主键。
	ProjectID          int64             // 关联的已收录项目。
	RunID              *[16]byte         // 所属运行。
	ObservedAt         time.Time         // 本次观察时间。
	Result             ObservationResult // 观察结果。
	MetadataBlobID     *int64            // 本次脱敏元数据 blob，可为空。
	ProjectBlobID      *int64            // 本次下载的源码 blob，跳过下载时为空。
	VersionID          *string           // 本次有效源码版本；跳过下载仍记录，失败时可为空。
	UpstreamModifiedAt *time.Time        // Scratch history.modified。
	RequestCount       *int32            // 本项目本轮上游请求总数。
	ResponseBytes      *int64            // 本项目本轮响应字节数。
	DurationMS         *int64            // 本项目本轮耗时（毫秒）。
	ErrorCode          *string           // 失败原因码。
}

// VersionHistoryReason 表示源码内容切换原因。
type VersionHistoryReason string

const (
	VersionHistoryFirstSeen     VersionHistoryReason = "first_seen"       // 首次保存源码。
	VersionHistoryContentChange VersionHistoryReason = "content_changed"  // 切换到新内容。
	VersionHistoryContentRevert VersionHistoryReason = "content_reverted" // 改回已出现过的内容。
)

// VersionHistory 对应 version_history，只记录源码内容切换。
// A→B→A 有两个去重版本和三条历史。按 ObservedAt、ObservationID 排序。
type VersionHistory struct {
	HistoryID          int64                // 源码切换事件 ID，主键。
	ProjectID          int64                // 所属项目 ID。
	VersionID          string               // 本次切换到的源码 hash。
	PreviousVersionID  *string              // 切换前源码 hash，首次为空，不是历史事件指针。
	ObservedAt         time.Time            // 观察到切换的时间。
	UpstreamModifiedAt *time.Time           // 对应的上游 modified。
	Reason             VersionHistoryReason // 首次、新内容或回退。
	ObservationID      int64                // 触发本次切换的观察，唯一引用。
}
