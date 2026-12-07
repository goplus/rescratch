package postgres

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
)

// CatalogPublicationOperation 由 Git Server 保存，发布方和发布 ID 共同标识一份固定回执。
type CatalogPublicationOperation struct {
	PublisherID   string
	PublicationID string
	ProjectID     int64
	RequestSHA256 string
	SourceRunID   *uuid.UUID // Sync 外部引用，独立导入时为空。
	SourceTaskID  *string
	ObservationID *int64 // 未产生业务观察时为空。
	ReceiptJSON   json.RawMessage
	PublishedAt   time.Time
}
