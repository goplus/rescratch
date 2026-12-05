package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// SyncCommitPlan 固定提交请求和待发布数据，恢复时沿用原操作 ID。
type SyncCommitPlan struct {
	PublicationID *string         `db:"publication_id"` // 新发布流程的回执键，旧计划为空。
	RequestSHA256 *string         `db:"request_sha256"`
	Phase         *string         `db:"phase"`
	ReceiptJSON   json.RawMessage `db:"receipt_json"`
	RunID         uuid.UUID       `db:"run_id"`
	ProjectID     int64           `db:"project_id"`
	RepoID        string          `db:"repo_id"`
	OperationID   string          `db:"operation_id"`
	Request       json.RawMessage `db:"request"`
	Publication   json.RawMessage `db:"publication"`
}

// PendingSourceRetry 保留已校验的源码。重新确认公开性和水位后，补件可复用该对象。
type PendingSourceRetry struct {
	ProjectID    int64      `db:"project_id"`
	RepoID       string     `db:"repo_id"`
	SourceSHA256 string     `db:"source_sha256"`
	ObservedAt   time.Time  `db:"observed_at"`
	Modified     *time.Time `db:"modified"`
}
