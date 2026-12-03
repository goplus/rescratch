package model

type Repository struct {
	RepoID       string  `db:"repo_id"`
	MainCommitID *string `db:"main_commit_id"`
}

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
	RepoID         string           `db:"repo_id"`
	CommitID       string           `db:"commit_id"`
	OperationID    string           `db:"operation_id"`
	Mode           CommitMode       `db:"mode"`
	ParentCommitID *string          `db:"parent_commit_id"`
	TreeDigest     string           `db:"tree_digest"`
	Files          []RepositoryFile `db:"files"`
}

type RepositoryFile struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
	Size   int64  `json:"size"`
}
