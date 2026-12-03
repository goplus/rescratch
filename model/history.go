package model

import "time"

// ProjectAttributeHistory 对应 project_attribute_history。
// 属性变化时关闭旧区间并开启新区间，区间语义为 [ValidFrom, ValidTo)。
type ProjectAttributeHistory struct {
	AttributeID            int64      `db:"attribute_id"`             // 属性历史主键。
	ProjectID              int64      `db:"project_id"`               // 所属项目 ID。
	ValidFrom              time.Time  `db:"valid_from"`               // 本区间起始观察时间。
	ValidTo                *time.Time `db:"valid_to"`                 // 区间终点，为空表示当前有效。
	Title                  *string    `db:"title"`                    // 该区间的标题。
	Description            *string    `db:"description"`              // 该区间的作品介绍。
	Instructions           *string    `db:"instructions"`             // 该区间的操作说明。
	ThumbnailObservationID *int64     `db:"thumbnail_observation_id"` // 最近一次验证本缩略图的观察。
	ThumbnailBlobID        *int64     `db:"thumbnail_blob_id"`        // 该区间的缩略图 blob。
	MetadataHash           string     `db:"metadata_hash"`            // 去除 token、stats 后的属性 hash。
	SourceObservationID    int64      `db:"source_observation_id"`    // 触发本区间的观察。
}

// ProjectMetricHistory 对应 project_metric_history，只有五项指标任一变化才开启新区间。
// 空指针表示上游未提供，不能用 0 代替；未接入独立评论采集时 Comments 为空。
type ProjectMetricHistory struct {
	MetricID            int64      `db:"metric_id"`             // 指标历史主键。
	ProjectID           int64      `db:"project_id"`            // 所属项目 ID。
	ValidFrom           time.Time  `db:"valid_from"`            // 本区间起始观察时间。
	ValidTo             *time.Time `db:"valid_to"`              // 区间终点，为空表示当前有效。
	Views               *int64     `db:"views"`                 // 浏览数。
	Loves               *int64     `db:"loves"`                 // 喜欢数。
	Favorites           *int64     `db:"favorites"`             // 收藏数。
	Remixes             *int64     `db:"remixes"`               // 改编数。
	Comments            *int64     `db:"comments"`              // 评论数，不保存评论正文。
	SourceObservationID int64      `db:"source_observation_id"` // 触发本区间的观察。
}

// RawMetadataSnapshot 对应 raw_metadata_snapshots，ProjectID、ObservedAt 为复合主键。
// 元数据原文去除 project_token 后保存在 Kodo；仅 stats 变化时不新增快照。
type RawMetadataSnapshot struct {
	ProjectID           int64     `db:"project_id"`            // 所属项目 ID。
	ObservedAt          time.Time `db:"observed_at"`           // 元数据快照观察时间。
	BlobID              int64     `db:"blob_id"`               // 关联 raw_metadata 类型 blob。
	MetadataHash        string    `db:"metadata_hash"`         // 脱敏元数据的规范化 hash。
	SourceObservationID int64     `db:"source_observation_id"` // 触发本快照的观察，唯一引用。
}
