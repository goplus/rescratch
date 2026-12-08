package archive

// ProjectFormat 表示上游原始项目文件格式。
type ProjectFormat string

const (
	ProjectFormatScratch3JSON ProjectFormat = "scratch3_json"   // Scratch 3 JSON。
	ProjectFormatScratch2JSON ProjectFormat = "scratch2_json"   // Scratch 2 JSON。
	ProjectFormatSB2Zip       ProjectFormat = "sb2_zip"         // Scratch 2 压缩包。
	ProjectFormatScratch1     ProjectFormat = "scratch1_binary" // Scratch 1.x 二进制文件。
	ProjectFormatUnknown      ProjectFormat = "unknown"         // 未识别格式，仍保留原文件。
)

// VersionAssetStatus 表示某版本对素材的引用状态。
type VersionAssetStatus string

const (
	VersionAssetStatusOK      VersionAssetStatus = "ok"       // 引用素材可用。
	VersionAssetStatusMissing VersionAssetStatus = "missing"  // 上游素材已确认缺失。
	VersionAssetStatusBadHash VersionAssetStatus = "bad_hash" // 素材校验失败。
	VersionAssetStatusLost    VersionAssetStatus = "lost"     // 原本已存的对象丢失。
)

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

// VersionHistoryReason 表示源码内容切换原因。
type VersionHistoryReason string

const (
	VersionHistoryFirstSeen     VersionHistoryReason = "first_seen"       // 首次保存源码。
	VersionHistoryContentChange VersionHistoryReason = "content_changed"  // 切换到新内容。
	VersionHistoryContentRevert VersionHistoryReason = "content_reverted" // 改回已出现过的内容。
)
