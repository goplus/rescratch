package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// ProjectFormat 表示上游原始项目文件格式。
type ProjectFormat string

const (
	ProjectFormatScratch3JSON ProjectFormat = "scratch3_json"   // Scratch 3 JSON。
	ProjectFormatScratch2JSON ProjectFormat = "scratch2_json"   // Scratch 2 JSON。
	ProjectFormatSB2Zip       ProjectFormat = "sb2_zip"         // Scratch 2 压缩包。
	ProjectFormatScratch1     ProjectFormat = "scratch1_binary" // Scratch 1.x 二进制文件。
	ProjectFormatUnknown      ProjectFormat = "unknown"         // 未识别格式，仍保留原文件。
)

// ProjectVersion 对应 project_versions，复合主键为 ProjectID、VersionID。
// 源码内容身份不可变；Complete 等完整性字段可因素材补齐或丢失而变化。
type ProjectVersion struct {
	RepoID            *string       `db:"repo_id"`
	CommitID          *string       `db:"commit_id"`
	ProjectID         int64         `db:"project_id"`          // 所属项目 ID。
	VersionID         string        `db:"version_id"`          // 原始项目文件字节的 SHA-256。
	Format            ProjectFormat `db:"format"`              // 原始文件格式。
	ByteSize          int64         `db:"byte_size"`           // 原始项目文件字节数。
	ProjectBlobID     int64         `db:"project_blob_id"`     // 项目文件对应的 blob。
	FirstSeenAt       time.Time     `db:"first_seen_at"`       // 首次观察到本内容的时间。
	AssetCount        int32         `db:"asset_count"`         // 引用的不同素材数量。
	MissingAssetCount int32         `db:"missing_asset_count"` // 当前缺失或损坏的素材数。
	Complete          bool          `db:"complete"`            // 当前是否可完整导出。
	IncompleteReason  *string       `db:"incomplete_reason"`   // 当前不完整原因摘要。
}

// VersionAssetStatus 表示某版本对素材的引用状态。
type VersionAssetStatus string

const (
	VersionAssetStatusOK      VersionAssetStatus = "ok"       // 引用素材可用。
	VersionAssetStatusMissing VersionAssetStatus = "missing"  // 上游素材已确认缺失。
	VersionAssetStatusBadHash VersionAssetStatus = "bad_hash" // 素材校验失败。
	VersionAssetStatusLost    VersionAssetStatus = "lost"     // 原本已存的对象丢失。
)

// ProjectVersionAsset 对应 project_version_assets，是版本与素材的多对多关联。
// ProjectID、VersionID、MD5Ext 为复合主键，前两者共同引用 ProjectVersion。
type ProjectVersionAsset struct {
	ProjectID     int64              `db:"project_id"`      // 所属项目 ID。
	VersionID     string             `db:"version_id"`      // 源码内容版本。
	MD5Ext        string             `db:"md5ext"`          // 关联的上游素材名。
	Status        VersionAssetStatus `db:"status"`          // 本版本引用的当前状态。
	FirstSeenAt   time.Time          `db:"first_seen_at"`   // 首次观察到引用的时间。
	LastCheckedAt *time.Time         `db:"last_checked_at"` // 最近验证时间。
}

// ObservationResult 表示单次观察的事实结果。
type ObservationResult string

const (
	ObservationResultOK    ObservationResult = "ok"    // 确认到有效源码版本，素材可以部分缺失。
	ObservationResultGone  ObservationResult = "gone"  // 已收录项目本轮上游元数据返回 404 或已确认作品非公开。
	ObservationResultError ObservationResult = "error" // 本次观察失败。
)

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
	PublisherID        *string                      `db:"publisher_id"`
	PublicationID      *string                      `db:"publication_id"`
	FilesComplete      *bool                        `db:"files_complete"`
	CollectionStatus   *ObservationCollectionStatus `db:"collection_status"` // 旧观察可能没有记录采集终态。
	MissingAssets      *[]MissingAsset              `db:"missing_assets"`    // NULL 表示未记录，空数组表示已确认无缺件。
	Attributes         json.RawMessage              `db:"attributes"`
	Metrics            json.RawMessage              `db:"metrics"`
	ThumbnailBlobID    *int64                       `db:"thumbnail_blob_id"`
	RepoID             *string                      `db:"repo_id"`
	CommitID           *string                      `db:"commit_id"`
	ObservationID      int64                        `db:"observation_id"`       // 内部观察 ID，主键。
	ProjectID          int64                        `db:"project_id"`           // 关联的已收录项目。
	RunID              *uuid.UUID                   `db:"run_id"`               // 所属运行。
	ObservedAt         time.Time                    `db:"observed_at"`          // 本次观察时间。
	Result             ObservationResult            `db:"result"`               // 观察结果。
	MetadataBlobID     *int64                       `db:"metadata_blob_id"`     // 本次脱敏元数据 blob，可为空。
	ProjectBlobID      *int64                       `db:"project_blob_id"`      // 本次下载的源码 blob，跳过下载时为空。
	VersionID          *string                      `db:"version_id"`           // 本次有效源码版本；跳过下载仍记录，失败时可为空。
	UpstreamModifiedAt *time.Time                   `db:"upstream_modified_at"` // Scratch history.modified。
	RequestCount       *int32                       `db:"request_count"`        // 本项目本轮上游请求总数。
	ResponseBytes      *int64                       `db:"response_bytes"`       // 本项目本轮响应字节数。
	DurationMS         *int64                       `db:"duration_ms"`          // 本项目本轮耗时（毫秒）。
	ErrorCode          *string                      `db:"error_code"`           // 失败原因码。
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
	HistoryID          int64                `db:"history_id"`           // 源码切换事件 ID，主键。
	ProjectID          int64                `db:"project_id"`           // 所属项目 ID。
	VersionID          string               `db:"version_id"`           // 本次切换到的源码 hash。
	PreviousVersionID  *string              `db:"previous_version_id"`  // 切换前源码 hash，首次为空，不是历史事件指针。
	ObservedAt         time.Time            `db:"observed_at"`          // 观察到切换的时间。
	UpstreamModifiedAt *time.Time           `db:"upstream_modified_at"` // 对应的上游 modified。
	Reason             VersionHistoryReason `db:"reason"`               // 首次、新内容或回退。
	ObservationID      int64                `db:"observation_id"`       // 触发本次切换的观察，唯一引用。
}
