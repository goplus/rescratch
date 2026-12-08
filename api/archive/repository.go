package archive

type CommitMode string

const (
	CommitModeMain     CommitMode = "main"
	CommitModeDetached CommitMode = "detached"
)

// SnapshotKind identifies whether a publication supplies files or reuses an existing commit.
type SnapshotKind string

const (
	SnapshotKindReplace SnapshotKind = "replace"
	SnapshotKindReuse   SnapshotKind = "reuse"
)

// RepositoryFile 的 JSON 字段顺序参与规范文件清单的摘要计算。
type RepositoryFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}
