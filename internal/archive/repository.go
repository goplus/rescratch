package archive

type Repository struct {
	RepoID       string
	MainCommitID *string
}

// RepositoryObject 将仓库内的内容摘要关联到共享的物理对象索引。
type RepositoryObject struct {
	RepoID string
	SHA256 string
	BlobID int64
}

type RepositoryCommit struct {
	Message        *string // 命令行提交说明，自动快照可为空。
	RepoID         string
	CommitID       string
	OperationID    string
	Mode           CommitMode
	ParentCommitID *string
	TreeDigest     string
	Files          []File
}
