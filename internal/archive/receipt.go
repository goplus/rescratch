package archive

import (
	"time"
)

type PublicationReceipt struct {
	IndexedNew         *bool          `json:"indexedNew,omitempty"`         // 仅元数据观察返回，本次是否新建作品索引
	ObservedModifiedAt *time.Time     `json:"observedModifiedAt,omitempty"` // 本次元数据观察的修改时间，与源码核验时间独立
	PublishedAt        time.Time      `json:"publishedAt"`
	FilesComplete      *bool          `json:"filesComplete"`
	MissingAssets      []MissingAsset `json:"missingAssets"`
	PublicationID      string         `json:"publicationId"`
	ProjectID          int64          `json:"projectId"`
	ObservationID      *int64         `json:"observationId"`
	VersionID          *string        `json:"versionId"`
	RepoID             string         `json:"repoId"`
	CommitID           *string        `json:"commitId"`
	HistoryID          *int64         `json:"historyId"`
	Status             string         `json:"collectionStatus"`
	SourceObservedAt   *time.Time     `json:"sourceObservedAt"`
	SourceModifiedAt   *time.Time     `json:"sourceModifiedAt"`
}

type CommitReceipt struct {
	OperationID      string  `json:"operationId"`
	CommitID         string  `json:"commitId"`
	TreeDigest       string  `json:"treeDigest"`
	Ref              *string `json:"ref"`
	PreviousCommitID *string `json:"previousCommitId"`
}
