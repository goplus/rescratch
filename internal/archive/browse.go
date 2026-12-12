package archive

type PublicRepository struct {
	ID        string `json:"repoId"`
	Head      string `json:"head"`
	Message   string `json:"message"`
	FileCount int    `json:"fileCount"`
}

type PublicCommit struct {
	ID      string `json:"commitId"`
	Parent  string `json:"parent"`
	Message string `json:"message"`
}
