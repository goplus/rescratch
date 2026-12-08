package archive

import "time"

// ProjectAttributeHistory 对应 project_attribute_history。
// 属性变化时关闭旧区间并开启新区间，区间语义为 [ValidFrom, ValidTo)。
type ProjectAttributeHistory struct {
	AttributeID         int64      // 属性历史主键。
	ProjectID           int64      // 所属项目 ID。
	ValidFrom           time.Time  // 本区间起始观察时间。
	ValidTo             *time.Time // 区间终点，为空表示当前有效。
	Title               *string    // 该区间的标题。
	Description         *string    // 该区间的作品介绍。
	Instructions        *string    // 该区间的操作说明。
	ThumbnailBlobID     *int64     // 该区间的缩略图 blob。
	MetadataHash        string     // 去除 token、stats 后的属性 hash。
	SourceObservationID int64      // 触发本区间的观察。
}

// ProjectMetricHistory 对应 project_metric_history，只有五项指标任一变化才开启新区间。
// 空指针表示上游未提供，不能用 0 代替；未接入独立评论采集时 Comments 为空。
type ProjectMetricHistory struct {
	MetricID            int64      // 指标历史主键。
	ProjectID           int64      // 所属项目 ID。
	ValidFrom           time.Time  // 本区间起始观察时间。
	ValidTo             *time.Time // 区间终点，为空表示当前有效。
	Views               *int64     // 浏览数。
	Loves               *int64     // 喜欢数。
	Favorites           *int64     // 收藏数。
	Remixes             *int64     // 改编数。
	Comments            *int64     // 评论数，不保存评论正文。
	SourceObservationID int64      // 触发本区间的观察。
}

// RawMetadataSnapshot 对应 raw_metadata_snapshots，项目、时间和来源观察共同定位快照。
// 多条观察可以引用同一份脱敏元数据文件。
type RawMetadataSnapshot struct {
	ProjectID           int64     // 所属项目 ID。
	ObservedAt          time.Time // 元数据快照观察时间。
	BlobID              int64     // 关联 raw_metadata 类型 blob。
	MetadataHash        string    // 脱敏元数据的规范化 hash。
	SourceObservationID int64     // 触发本快照的观察，唯一引用。
}
