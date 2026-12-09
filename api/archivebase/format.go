package archivebase

// ProjectFormat 表示上游原始项目文件格式。
type ProjectFormat string

const (
	ProjectFormatScratch3JSON ProjectFormat = "scratch3_json"   // Scratch 3 JSON。
	ProjectFormatScratch2JSON ProjectFormat = "scratch2_json"   // Scratch 2 JSON。
	ProjectFormatSB2Zip       ProjectFormat = "sb2_zip"         // Scratch 2 压缩包。
	ProjectFormatScratch1     ProjectFormat = "scratch1_binary" // Scratch 1.x 二进制文件。
	ProjectFormatUnknown      ProjectFormat = "unknown"         // 未识别格式，仍保留原文件。
)

// VersionHistoryReason 表示源码内容切换原因。
type VersionHistoryReason string

const (
	VersionHistoryFirstSeen     VersionHistoryReason = "first_seen"       // 首次保存源码。
	VersionHistoryContentChange VersionHistoryReason = "content_changed"  // 切换到新内容。
	VersionHistoryContentRevert VersionHistoryReason = "content_reverted" // 改回已出现过的内容。
)
