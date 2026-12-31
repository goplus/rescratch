package schedulerapi

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"
)

const ExecutorPushPath = "/internal/v1/scheduler/executor/push"

type PushState string

const (
	PushSucceeded       PushState = "succeeded"
	PushRetryableFailed PushState = "retryable_failed"
	PushPermanentFailed PushState = "permanent_failed"
	PushCancelled       PushState = "cancelled"
)

func (s PushState) valid() bool {
	return s == PushSucceeded || s == PushRetryableFailed || s == PushPermanentFailed || s == PushCancelled
}

type PushReport struct {
	ResultRef    string          `json:"result_ref,omitempty"`
	ItemID       string          `json:"item_id"`
	LeaseID      string          `json:"lease_id"`
	State        PushState       `json:"state"`
	Result       json.RawMessage `json:"result,omitempty"`
	ActualUsage  ResourceVector  `json:"actual_usage,omitempty"`
	DurationMS   *int64          `json:"duration_ms,omitempty"`
	FinishedAt   *time.Time      `json:"finished_at,omitempty"`
	ErrorCode    string          `json:"error_code,omitempty"`
	ErrorMessage string          `json:"error_message,omitempty"`
	RetryAt      *time.Time      `json:"retry_at,omitempty"`
}

func (r PushReport) Validate() error {
	if strings.TrimSpace(r.ItemID) == "" || strings.TrimSpace(r.LeaseID) == "" || !r.State.valid() {
		return errors.New("invalid push report identity or state")
	}
	if len(r.Result) > 64<<10 || len(r.Result) > 0 && !json.Valid(r.Result) {
		return errors.New("invalid push result")
	}
	if r.ActualUsage.Validate() != nil || r.DurationMS != nil && *r.DurationMS < 0 {
		return errors.New("invalid push usage or duration")
	}
	if r.RetryAt != nil && r.State != PushRetryableFailed {
		return errors.New("retry_at is only valid for retryable failures")
	}
	if r.RetryAt != nil && r.RetryAt.IsZero() {
		return errors.New("retry_at must not be zero")
	}
	return nil
}

type PushRequest struct {
	Reports []PushReport `json:"reports"`
}

func (r PushRequest) Validate() error {
	if len(r.Reports) < 1 || len(r.Reports) > 256 {
		return errors.New("reports must contain between 1 and 256 items")
	}
	for i, report := range r.Reports {
		if err := report.Validate(); err != nil {
			return fmt.Errorf("invalid report at index %d: %w", i, err)
		}
	}
	return nil
}

type PushItemResult struct {
	ItemID string    `json:"item_id"`
	State  PushState `json:"state,omitempty"`
	Code   string    `json:"code,omitempty"`
}

type PushResponse struct {
	Accepted  []PushItemResult `json:"accepted"`
	Duplicate []PushItemResult `json:"duplicate"`
	Rejected  []PushItemResult `json:"rejected"`
}

type PullLease struct {
	ItemID     string
	LeaseID    string
	DispatchID string
}
