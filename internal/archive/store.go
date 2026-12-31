package archive

import (
	"encoding/json"
	"time"
)

type RepoID = string
type ObservationID = int64

type PublicationKey struct{ Publisher, ID string }

type Publication struct {
	Key       PublicationKey
	ProjectID int64
	Digest    string
}

type Receipt json.RawMessage
type PublicationRecord struct {
	Key           PublicationKey
	ProjectID     int64
	Digest        string
	Receipt       Receipt
	SourceRunID   *[16]byte
	SourceTaskID  string
	ObservationID *ObservationID
	PublishedAt   time.Time
}
