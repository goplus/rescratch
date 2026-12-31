package schedulerapi

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const ExecutorPullPath = "/internal/v1/scheduler/executor/pull"

// PullRequest 控制一次批量领取。Core 按到期顺序原子领取可执行任务。
type PullRequest struct {
	MaxItems int `json:"max_items"`
	WaitMS   int `json:"wait_ms"`
}

func (r PullRequest) Validate() error {
	if r.MaxItems < 1 || r.MaxItems > 256 {
		return errors.New("max_items must be between 1 and 256")
	}
	if r.WaitMS < 0 || r.WaitMS > 5000 {
		return errors.New("wait_ms must be between 0 and 5000")
	}
	return nil
}

type PullItem struct {
	DispatchID        string          `json:"dispatch_id"`
	AttemptID         string          `json:"attempt_id"`
	Deadline          *time.Time      `json:"deadline,omitempty"`
	Checkpoint        json.RawMessage `json:"checkpoint,omitempty"`
	CheckpointVersion int64           `json:"checkpoint_version,omitempty"`
	ItemID            string          `json:"item_id"`
	ProjectID         int64           `json:"project_id"`
	TaskType          string          `json:"task_type"`
	Payload           json.RawMessage `json:"payload"`
	LeaseID           string          `json:"lease_id"`
	LeaseExpiresAt    time.Time       `json:"lease_expires_at"`
}

type PullResponse struct {
	Items           []PullItem `json:"items"`
	QueueDepth      int        `json:"queue_depth"` // 本进程估算值，不能用于判定队列为空
	NextPollAfterMS int        `json:"next_poll_after_ms"`
}

// PullIdentity 是从令牌和会话头解析出的调用方身份。
type PullIdentity struct {
	ExecutorID string
	SessionID  string
}

func (i PullIdentity) Validate() error {
	if strings.TrimSpace(i.ExecutorID) == "" || strings.TrimSpace(i.SessionID) == "" {
		return errors.New("executor identity and session are required")
	}
	return nil
}
