package archive

// CollectionResultStatus 表示单项目在本轮中的任务状态。
type CollectionResultStatus string

const (
	CollectionResultPending      CollectionResultStatus = "pending"      // 等待领取。
	CollectionResultCollecting   CollectionResultStatus = "collecting"   // 正在采集。
	CollectionResultComplete     CollectionResultStatus = "complete"     // 源码和引用素材完整。
	CollectionResultPartial      CollectionResultStatus = "partial"      // 源码取得，存在已确认缺件或损坏素材。
	CollectionResultInaccessible CollectionResultStatus = "inaccessible" // 本轮元数据返回 404 或确认非公开。
	CollectionResultFailed       CollectionResultStatus = "failed"       // 重试后仍失败或无法确认缺件原因。
)

// MissingAssetReason 表示缺件原因，与包含 ok 的 VersionAssetStatus 分开。
type MissingAssetReason string

const (
	MissingAssetReasonMissing MissingAssetReason = "missing"  // 已确认上游缺失。
	MissingAssetReasonBadHash MissingAssetReason = "bad_hash" // 下载内容 MD5 不匹配。
	MissingAssetReasonLost    MissingAssetReason = "lost"     // 先前保存的本地对象丢失。
)

// MissingAsset 定义每轮缺件快照，原因使用独立的 MissingAssetReason 常量。
type MissingAsset struct {
	MD5Ext string             `json:"md5ext"` // 上游素材文件名。
	Reason MissingAssetReason `json:"reason"` // 缺失、MD5 不匹配或本地对象丢失。
}

// CollectionRunStatus 表示一轮固定清单采集的运行状态。
type CollectionRunStatus string

const (
	CollectionRunStatusRunning   CollectionRunStatus = "running"   // 正在运行。
	CollectionRunStatusSucceeded CollectionRunStatus = "succeeded" // 本轮全部项目已处理完，不表示全部成功。
	CollectionRunStatusFailed    CollectionRunStatus = "failed"    // 运行发生系统级失败。
	CollectionRunStatusCancelled CollectionRunStatus = "cancelled" // 本轮被取消。
)

// ControlAction 表示限速控制动作。
type ControlAction string

const (
	ControlActionThrottle ControlAction = "throttle" // 降低请求速率。
	ControlActionPause    ControlAction = "pause"    // 暂停请求。
	ControlActionResume   ControlAction = "resume"   // 恢复请求。
)

// EndpointKind 表示上游接口类型，与 HTTP 重试记录和响应时间统计对应。
type EndpointKind string

const (
	EndpointMetadata    EndpointKind = "metadata"     // 项目元数据接口。
	EndpointProjectFile EndpointKind = "project_file" // 项目源码下载接口。
	EndpointAsset       EndpointKind = "asset"        // 主要素材 CDN。
	EndpointAssetBackup EndpointKind = "asset_backup" // 备用素材 CDN。
	EndpointProfile     EndpointKind = "profile"
	EndpointAvatar      EndpointKind = "avatar"
	EndpointComments    EndpointKind = "comments"
	EndpointReplies     EndpointKind = "replies"
	EndpointThumbnail   EndpointKind = "thumbnail" // 项目缩略图接口。
)
