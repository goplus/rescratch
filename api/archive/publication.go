// Package archive 定义归档接口共用的数据类型，以及 Sync 与 Git Server 之间的私有发布与回执格式。
package archive

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	"github.com/goplus/rescratch/api/archivebase"
)

type Source struct {
	RepositoryFile
	Format archivebase.ProjectFormat `json:"format"`
}
type Asset struct {
	MD5Ext string                         `json:"md5ext"`
	Status archivebase.VersionAssetStatus `json:"status"`
	*Object
}
type Provenance struct {
	RunID  *uuid.UUID `json:"runId,omitempty"`
	TaskID string     `json:"taskId,omitempty"`
}
type Snapshot struct {
	Kind         archivebase.SnapshotKind `json:"kind"`
	ExpectedHead *string                  `json:"expectedHead,omitempty"`
	CommitID     string                   `json:"commitId,omitempty"`
	Files        []RepositoryFile         `json:"files,omitempty"`
}
type RequestSummary struct {
	RequestCount  *int32 `json:"requestCount"`
	ResponseBytes *int64 `json:"responseBytes"`
	DurationMS    *int64 `json:"durationMs"`
}
type Publication struct {
	ObservedAt     time.Time                     `json:"observedAt"`
	Result         archivebase.ObservationResult `json:"result"`
	Status         CollectionResultStatus        `json:"collectionStatus"`
	Provenance     *Provenance                   `json:"provenance,omitempty"`
	Metadata       *Metadata                     `json:"metadata,omitempty"`
	Metrics        *Metrics                      `json:"metrics,omitempty"`
	RepoID         string                        `json:"repoId"`
	Source         *Source                       `json:"source,omitempty"`
	Assets         []Asset                       `json:"assets,omitempty"`
	Snapshot       *Snapshot                     `json:"snapshot,omitempty"`
	Thumbnail      *Object                       `json:"thumbnail,omitempty"`
	RawMetadata    *Object                       `json:"rawMetadata,omitempty"`
	RequestSummary *RequestSummary               `json:"requestSummary,omitempty"`
	ErrorCode      string                        `json:"errorCode,omitempty"`
}

// MarshalPublication encodes the HTTP request saved by Sync for replay. A replace
// always carries expectedHead, including null for the first commit. Git Server
// uses the ordinary Publication encoding for its persisted idempotency digest.
func MarshalPublication(p Publication) ([]byte, error) {
	if p.Snapshot == nil || p.Snapshot.Kind != archivebase.SnapshotKindReplace {
		return json.Marshal(p)
	}
	snapshot := struct {
		*Snapshot
		ExpectedHead *string `json:"expectedHead"`
	}{p.Snapshot, p.Snapshot.ExpectedHead}
	return json.Marshal(struct {
		*Publication
		Snapshot any `json:"snapshot"`
	}{&p, snapshot})
}

type Receipt struct {
	MirrorImages       bool                   `json:"mirrorImages,omitempty"`
	IndexedNew         *bool                  `json:"indexedNew,omitempty"`         // 仅元数据观察返回，本次是否新建作品索引
	ObservedModifiedAt *time.Time             `json:"observedModifiedAt,omitempty"` // 本次元数据观察的修改时间，与源码核验时间独立
	PublishedAt        time.Time              `json:"publishedAt"`
	FilesComplete      *bool                  `json:"filesComplete"`
	MissingAssets      []MissingAsset         `json:"missingAssets"`
	PublicationID      string                 `json:"publicationId"`
	ProjectID          int64                  `json:"projectId"`
	ObservationID      *int64                 `json:"observationId"`
	VersionID          *string                `json:"versionId"`
	RepoID             string                 `json:"repoId"`
	CommitID           *string                `json:"commitId"`
	HistoryID          *int64                 `json:"historyId"`
	Status             CollectionResultStatus `json:"collectionStatus"`
	SourceObservedAt   *time.Time             `json:"sourceObservedAt"`
	SourceModifiedAt   *time.Time             `json:"sourceModifiedAt"`
}

type ProjectRepo struct {
	ProjectID int64  `json:"projectId"`
	RepoID    string `json:"repoId"`
}

type State struct {
	ProjectID         int64      `json:"projectId"`
	Exists            bool       `json:"exists"`
	RepoID            string     `json:"repoId"`
	Head              *string    `json:"headCommitId"`
	Status            *string    `json:"status,omitempty"`
	LastObservedAt    *time.Time `json:"lastObservedAt,omitempty"`
	Current           *Version   `json:"currentVersion"`
	Thumbnail         *Object    `json:"thumbnail"`
	ThumbnailModified *time.Time `json:"thumbnailModifiedAt,omitempty"`
	RawMetadata       *Object    `json:"rawMetadata"`
}
