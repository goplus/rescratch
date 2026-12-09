package web

import (
	"time"

	"github.com/google/uuid"
)

type ArchiveEvent struct {
	Kind             string    `json:"kind"`
	ProjectID        int64     `json:"projectId"`
	VersionID        string    `json:"versionId"`
	PublishedAt      time.Time `json:"publishedAt"`
	CollectionStatus string    `json:"collectionStatus"`
}

type AdminArchiveEvent struct {
	ArchiveEvent
	RunID *uuid.UUID `json:"runId"`
}

type ArchiveEventsPage[T any] struct {
	From       *time.Time `json:"from"`
	To         time.Time  `json:"to"`
	Items      []T        `json:"items"`
	Limit      int        `json:"limit"`
	NextMarker string     `json:"nextMarker,omitempty"`
}
