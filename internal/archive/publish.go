package archive

import (
	"time"

	"github.com/goplus/rescratch/api/archivebase"
)

type ProjectPublication struct {
	ObservedAt     time.Time                     `json:"observedAt"`
	Result         archivebase.ObservationResult `json:"result"`
	Status         string                        `json:"collectionStatus"`
	Provenance     *Provenance                   `json:"provenance,omitempty"`
	Metadata       *Metadata                     `json:"metadata,omitempty"`
	Metrics        *Metrics                      `json:"metrics,omitempty"`
	RepoID         string                        `json:"repoId"`
	Source         *Source                       `json:"source,omitempty"`
	Assets         []PublishedAsset              `json:"assets,omitempty"`
	Snapshot       *PublicationSnapshot          `json:"snapshot,omitempty"`
	Thumbnail      *Object                       `json:"thumbnail,omitempty"`
	RawMetadata    *Object                       `json:"rawMetadata,omitempty"`
	RequestSummary *RequestSummary               `json:"requestSummary,omitempty"`
	ErrorCode      string                        `json:"errorCode,omitempty"`
}

type PublishedAsset struct {
	MD5Ext string                         `json:"md5ext"`
	Status archivebase.VersionAssetStatus `json:"status"`
	*Object
}

type Source struct {
	File
	Format archivebase.ProjectFormat `json:"format"`
}

type PublicationSnapshot struct {
	Kind         archivebase.SnapshotKind `json:"kind"`
	ExpectedHead *string                  `json:"expectedHead,omitempty"`
	CommitID     string                   `json:"commitId,omitempty"`
	Files        []File                   `json:"files,omitempty"`
}

type Provenance struct {
	RunID  *string `json:"runId,omitempty"`
	TaskID string  `json:"taskId,omitempty"`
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
		ID              *int64  `json:"id"`
		Username        *string `json:"username"`
		AvatarAvailable bool    `json:"avatarAvailable,omitempty"`
	} `json:"author"`
	Remix *struct {
		Parent *int64 `json:"parent"`
		Root   *int64 `json:"root"`
	} `json:"remix,omitempty"`
}

type Metrics struct {
	Views     *int64 `json:"views"`
	Loves     *int64 `json:"loves"`
	Favorites *int64 `json:"favorites"`
	Remixes   *int64 `json:"remixes"`
	Comments  *int64 `json:"comments"`
}

type RequestSummary struct {
	RequestCount  *int32 `json:"requestCount"`
	ResponseBytes *int64 `json:"responseBytes"`
	DurationMS    *int64 `json:"durationMs"`
}

type State struct {
	ProjectID         int64             `json:"projectId"`
	Exists            bool              `json:"exists"`
	RepoID            string            `json:"repoId"`
	Head              *string           `json:"headCommitId"`
	Status            *string           `json:"status,omitempty"`
	LastObservedAt    *time.Time        `json:"lastObservedAt,omitempty"`
	Current           *PublishedVersion `json:"currentVersion"`
	Thumbnail         *Object           `json:"thumbnail"`
	ThumbnailModified *time.Time        `json:"thumbnailModifiedAt,omitempty"`
	RawMetadata       *Object           `json:"rawMetadata"`
}

type PublishedVersion struct {
	VersionID string           `json:"versionId"`
	CommitID  string           `json:"commitId"`
	Modified  *time.Time       `json:"upstreamModifiedAt"`
	Source    Source           `json:"source"`
	Complete  bool             `json:"complete"`
	Files     []File           `json:"files"`
	Assets    []PublishedAsset `json:"assets"`
}
