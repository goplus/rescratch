package archive

import (
	"time"
)

type PublicationReceipt struct {
	PublishedAt      time.Time      `json:"publishedAt"`
	FilesComplete    *bool          `json:"filesComplete"`
	MissingAssets    []MissingAsset `json:"missingAssets"`
	PublicationID    string         `json:"publicationId"`
	ProjectID        int64          `json:"projectId"`
	ObservationID    *int64         `json:"observationId"`
	VersionID        *string        `json:"versionId"`
	RepoID           string         `json:"repoId"`
	CommitID         *string        `json:"commitId"`
	HistoryID        *int64         `json:"historyId"`
	Status           string         `json:"collectionStatus"`
	SourceObservedAt *time.Time     `json:"sourceObservedAt"`
	SourceModifiedAt *time.Time     `json:"sourceModifiedAt"`
}

type CommitReceipt struct {
	OperationID      string  `json:"operationId"`
	CommitID         string  `json:"commitId"`
	TreeDigest       string  `json:"treeDigest"`
	Ref              *string `json:"ref"`
	PreviousCommitID *string `json:"previousCommitId"`
}
