package syncapi

import (
	"context"
	"fmt"
	"net/http"
	"time"

	"github.com/google/uuid"
)

const ScheduleSubmissionsPath = "/internal/v1/sync/schedule/submissions"

type SubmissionStatus string

const (
	SubmissionSubmitting SubmissionStatus = "submitting"
	SubmissionAccepted   SubmissionStatus = "accepted"
	SubmissionFailed     SubmissionStatus = "failed"
	SubmissionUnknown    SubmissionStatus = "unknown"
)

type Submission struct {
	ClientRequestID string           `json:"clientRequestId"`
	Status          SubmissionStatus `json:"status"`
	RunID           *uuid.UUID       `json:"runId"`
	AttemptCount    int              `json:"attemptCount"`
	StartedAt       time.Time        `json:"startedAt"`
	UpdatedAt       time.Time        `json:"updatedAt"`
	ErrorCode       *string          `json:"errorCode"`
}

type SubmissionsPage struct {
	ReportPage[Submission]
	From *time.Time `json:"from"`
	To   time.Time  `json:"to"`
}

type SubmissionAction string

const (
	SubmissionStart  SubmissionAction = "start"
	SubmissionSend   SubmissionAction = "send"
	SubmissionFinish SubmissionAction = "finish"
)

type SubmissionUpdate struct {
	ClientRequestID string           `json:"clientRequestId"`
	Action          SubmissionAction `json:"action"`
	Attempt         int              `json:"attempt,omitempty"`
	Status          SubmissionStatus `json:"status,omitempty"`
	RunID           *uuid.UUID       `json:"runId,omitempty"`
	ErrorCode       string           `json:"errorCode,omitempty"`
}

type SubmissionAttempt struct {
	Attempt int `json:"attempt"`
}

func RecordSubmission(ctx context.Context, client *http.Client, baseURL, token string, update SubmissionUpdate) (int, error) {
	var result SubmissionAttempt
	err := post(ctx, client, baseURL, token, ScheduleSubmissionsPath, update, &result)
	if err == nil && (result.Attempt <= 0 || update.Attempt != 0 && result.Attempt != update.Attempt) {
		err = fmt.Errorf("invalid submission attempt acknowledgement")
	}
	return result.Attempt, err
}
