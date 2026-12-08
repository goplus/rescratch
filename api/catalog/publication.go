// Package catalog 定义 Sync 与 Git Server 之间的私有发布契约。
package catalog

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
)

type Object = archiveapi.Object
type Source struct {
	archiveapi.RepositoryFile
	Format archiveapi.ProjectFormat `json:"format"`
}
type Asset struct {
	MD5Ext string                        `json:"md5ext"`
	Status archiveapi.VersionAssetStatus `json:"status"`
	*Object
}
type Metrics struct {
	Views     *int64 `json:"views"`
	Loves     *int64 `json:"loves"`
	Favorites *int64 `json:"favorites"`
	Remixes   *int64 `json:"remixes"`
	Comments  *int64 `json:"comments"`
}
type Metadata struct {
	ID           int64   `json:"id"`
	Public       *bool   `json:"public"`
	Title        *string `json:"title"`
	Description  *string `json:"description"`
	Instructions *string `json:"instructions"`
	History      struct {
		Created  *time.Time `json:"created"`
		Modified *time.Time `json:"modified"`
		Shared   *time.Time `json:"shared"`
	} `json:"history"`
	Author struct {
		ID       *int64  `json:"id"`
		Username *string `json:"username"`
	} `json:"author"`
	Remix *struct {
		Parent *int64 `json:"parent"`
		Root   *int64 `json:"root"`
	} `json:"remix,omitempty"`
}
type Provenance struct {
	RunID  *uuid.UUID `json:"runId,omitempty"`
	TaskID string     `json:"taskId,omitempty"`
}
type Snapshot struct {
	Kind         archiveapi.SnapshotKind     `json:"kind"`
	ExpectedHead *string                     `json:"expectedHead,omitempty"`
	CommitID     string                      `json:"commitId,omitempty"`
	Files        []archiveapi.RepositoryFile `json:"files,omitempty"`
}
type RequestSummary struct {
	RequestCount  *int32 `json:"requestCount"`
	ResponseBytes *int64 `json:"responseBytes"`
	DurationMS    *int64 `json:"durationMs"`
}
type Publication struct {
	ObservedAt     time.Time                         `json:"observedAt"`
	Result         archiveapi.ObservationResult      `json:"result"`
	Status         archiveapi.CollectionResultStatus `json:"collectionStatus"`
	Provenance     *Provenance                       `json:"provenance,omitempty"`
	Metadata       *Metadata                         `json:"metadata,omitempty"`
	Metrics        *Metrics                          `json:"metrics,omitempty"`
	RepoID         string                            `json:"repoId"`
	Source         *Source                           `json:"source,omitempty"`
	Assets         []Asset                           `json:"assets,omitempty"`
	Snapshot       *Snapshot                         `json:"snapshot,omitempty"`
	Thumbnail      *Object                           `json:"thumbnail,omitempty"`
	RawMetadata    *Object                           `json:"rawMetadata,omitempty"`
	RequestSummary *RequestSummary                   `json:"requestSummary,omitempty"`
	ErrorCode      string                            `json:"errorCode,omitempty"`
}

// MarshalPublication encodes the HTTP request saved by Sync for replay. A replace
// always carries expectedHead, including null for the first commit. Git Server
// uses the ordinary Publication encoding for its persisted idempotency digest.
func MarshalPublication(p Publication) ([]byte, error) {
	if p.Snapshot == nil || p.Snapshot.Kind != archiveapi.SnapshotKindReplace {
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
	PublishedAt      time.Time                         `json:"publishedAt"`
	FilesComplete    *bool                             `json:"filesComplete"`
	MissingAssets    []archiveapi.MissingAsset         `json:"missingAssets"`
	PublicationID    string                            `json:"publicationId"`
	ProjectID        int64                             `json:"projectId"`
	ObservationID    *int64                            `json:"observationId"`
	VersionID        *string                           `json:"versionId"`
	RepoID           string                            `json:"repoId"`
	CommitID         *string                           `json:"commitId"`
	HistoryID        *int64                            `json:"historyId"`
	Status           archiveapi.CollectionResultStatus `json:"collectionStatus"`
	SourceObservedAt *time.Time                        `json:"sourceObservedAt"`
	SourceModifiedAt *time.Time                        `json:"sourceModifiedAt"`
}
type Version struct {
	VersionID string                      `json:"versionId"`
	CommitID  string                      `json:"commitId"`
	Modified  *time.Time                  `json:"upstreamModifiedAt"`
	Source    Source                      `json:"source"`
	Complete  bool                        `json:"complete"`
	Files     []archiveapi.RepositoryFile `json:"files"`
	Assets    []Asset                     `json:"assets"`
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
