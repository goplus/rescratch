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
