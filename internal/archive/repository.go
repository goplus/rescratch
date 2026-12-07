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
