package archive

type CommitMode string

const (
	CommitModeMain     CommitMode = "main"
	CommitModeDetached CommitMode = "detached"
)

type RepositoryCommit struct {
	Message        *string // 命令行提交说明，自动快照可为空。
	RepoID         string
	CommitID       string
	OperationID    string
	Mode           CommitMode
	ParentCommitID *string
	TreeDigest     string
	Files          []RepositoryFile
}

// RepositoryFile 的 JSON 字段顺序参与规范文件清单的摘要计算。
type RepositoryFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}
