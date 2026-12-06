package model

type Repository struct {
	RepoID       string  `db:"repo_id"`
	MainCommitID *string `db:"main_commit_id"`
}

// RepositoryObject 将仓库内的内容摘要关联到共享的物理对象索引。
type RepositoryObject struct {
	RepoID string `db:"repo_id"`
	SHA256 string `db:"sha256"`
	BlobID int64  `db:"blob_id"`
}

type CommitMode string

const (
	CommitModeMain     CommitMode = "main"
	CommitModeDetached CommitMode = "detached"
)

type RepositoryCommit struct {
	Message        *string          `db:"message"` // 命令行提交说明，自动快照可为空。
	RepoID         string           `db:"repo_id"`
	CommitID       string           `db:"commit_id"`
	OperationID    string           `db:"operation_id"`
	Mode           CommitMode       `db:"mode"`
	ParentCommitID *string          `db:"parent_commit_id"`
	TreeDigest     string           `db:"tree_digest"`
	Files          []RepositoryFile `db:"files"`
}

// RepositoryFile 的 JSON 字段顺序参与规范文件清单的摘要计算。
type RepositoryFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}
