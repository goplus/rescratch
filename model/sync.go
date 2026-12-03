package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

type SyncCommitPlan struct {
	RunID       uuid.UUID       `db:"run_id"`
	ProjectID   int64           `db:"project_id"`
	RepoID      string          `db:"repo_id"`
	OperationID string          `db:"operation_id"`
	Request     json.RawMessage `db:"request"`
	Publication json.RawMessage `db:"publication"`
}

type PendingSourceRetry struct {
	ProjectID    int64      `db:"project_id"`
	RepoID       string     `db:"repo_id"`
	SourceSHA256 string     `db:"source_sha256"`
	ObservedAt   time.Time  `db:"observed_at"`
	Modified     *time.Time `db:"modified"`
}
