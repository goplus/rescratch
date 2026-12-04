package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// CatalogPublicationOperation 由 Git Server 保存，发布方和发布 ID 共同标识一份固定回执。
type CatalogPublicationOperation struct {
	PublisherID   string          `db:"publisher_id"`
	PublicationID string          `db:"publication_id"`
	ProjectID     int64           `db:"project_id"`
	RequestSHA256 string          `db:"request_sha256"`
	SourceRunID   *uuid.UUID      `db:"source_run_id"` // Sync 外部引用，独立导入时为空。
	SourceTaskID  *string         `db:"source_task_id"`
	ObservationID *int64          `db:"observation_id"` // 未产生业务观察时为空。
	ReceiptJSON   json.RawMessage `db:"receipt_json"`
	PublishedAt   time.Time       `db:"published_at"`
}
