package archive

type Repository struct {
	RepoID       string
	MainCommitID *string
}

// RepositoryObject 以仓库与内容摘要定位对象。
type RepositoryObject struct {
	RepoID string
	SHA256 string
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
