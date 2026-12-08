package collect

import (
	"encoding/json"

	"github.com/google/uuid"
)

// SyncCommitPlan 固定提交请求和待发布数据，恢复时沿用原操作 ID。
type SyncCommitPlan struct {
	PublicationID *string // 新发布流程的回执键，旧计划为空。
	RequestSHA256 *string
	Phase         *string
	ReceiptJSON   json.RawMessage
	RunID         uuid.UUID
	ProjectID     int64
	RepoID        string
	OperationID   string
	Request       json.RawMessage
	Publication   json.RawMessage
}
