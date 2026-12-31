package schedulerapi

import (
	"encoding/json"
	"errors"
	"strings"
	"time"
)

const (
	BatchSubmitPath = "/internal/v1/scheduler/tasks:batchSubmit"
	ResultsPullPath = "/internal/v1/scheduler/results:pull"
	ResultsAckPath  = "/internal/v1/scheduler/results:ack"
)

// BatchSubmitRequest 是 Discovery 一次提交的一批任务。
type BatchSubmitRequest struct {
	Admission string            `json:"admission,omitempty"` // prefix 连续受理，默认 independent
	Group     string            `json:"group"`
	TaskType  string            `json:"task_type"`
	Items     []BatchSubmitTask `json:"items"`
}

func (r BatchSubmitRequest) Validate() error {
	if r.Admission != "" && r.Admission != "prefix" && r.Admission != "independent" {
		return errors.New("unknown admission mode")
	}
	if strings.TrimSpace(r.Group) == "" || strings.TrimSpace(r.TaskType) == "" {
		return errors.New("group and task_type are required")
	}
	if len(r.Items) < 1 || len(r.Items) > 2000 {
		return errors.New("items must contain between 1 and 2000 items")
	}
	seen := make(map[string]bool, len(r.Items))
	for _, item := range r.Items {
		if seen[item.WorkKey] {
			return errors.New("work keys must be unique")
		}
		seen[item.WorkKey] = true
	}
	return nil
}

type BatchSubmitTask struct {
	SubmittedAt         *time.Time      `json:"submitted_at,omitempty"` // 原单首次提交时间，重发不变
	WorkKey             string          `json:"work_key"`
	DedupeKey           *string         `json:"dedupe_key,omitempty"`
	Payload             json.RawMessage `json:"payload"`
	ExpectedValue       int64           `json:"expected_value"`
	EstimatedUsage      ResourceVector  `json:"estimated_usage,omitempty"`
	EstimatedDurationMS *int64          `json:"estimated_duration_ms,omitempty"`
	EligibleAt          time.Time       `json:"eligible_at"`
	DueAt               *time.Time      `json:"due_at,omitempty"`
	ExpiresAt           *time.Time      `json:"expires_at,omitempty"`
}

type BatchSubmitItem struct {
	WorkKey   string `json:"work_key"`
	TaskID    string `json:"task_id,omitempty"`
	Status    string `json:"status"` // accepted、reused、rejected、already_acked、not_attempted
	Code      string `json:"code,omitempty"`
	Retryable bool   `json:"retryable"`
}

type BatchSubmitResponse struct {
	AcceptedCount     int               `json:"accepted_count"` // accepted 和 reused 的项数
	Group             string            `json:"group"`
	RemainingCapacity *int64            `json:"remaining_capacity"`
	RetryAfterMS      int64             `json:"retry_after_ms"`
	Items             []BatchSubmitItem `json:"items"`
}

type ResultsPullRequest struct {
	Limit int `json:"limit"`
}

func (r ResultsPullRequest) Validate() error {
	if r.Limit < 0 || r.Limit > 1000 {
		return errors.New("limit must be between 0 and 1000")
	}
	return nil
}

type ResultsPullResponse struct {
	Items           []TaskSnapshot `json:"items"`
	NextPollAfterMS int64          `json:"next_poll_after_ms"`
}

type ResultsAckRequest struct {
	TaskIDs []string `json:"task_ids"`
}

func (r ResultsAckRequest) Validate() error {
	if len(r.TaskIDs) < 1 || len(r.TaskIDs) > 1000 {
		return errors.New("task_ids must contain between 1 and 1000 items")
	}
	seen := make(map[string]struct{}, len(r.TaskIDs))
	for _, id := range r.TaskIDs {
		if _, ok := seen[id]; ok {
			return errors.New("task_ids must be unique")
		}
		seen[id] = struct{}{}
	}
	return nil
}

type ResultsAckItem struct {
	TaskID string `json:"task_id"`
	Status string `json:"status"` // acked、already_acked、rejected
	Code   string `json:"code,omitempty"`
}

type ResultsAckResponse struct {
	Items []ResultsAckItem `json:"items"`
}
