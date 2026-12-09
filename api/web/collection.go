package web

import (
	"time"

	"github.com/google/uuid"
	syncapi "github.com/goplus/rescratch/api/sync"
)

type CollectionControlEventResponse = syncapi.CollectionControlEventResponse
type CollectionRunSummaryResponse = syncapi.CollectionRunSummaryResponse
type ListCollectionRunsResponse = syncapi.ReportPage[CollectionRunSummaryResponse]

// Web 对外展示已知回执字段，Sync 的私有报告保留存入数据库时的 JSON。
type CollectionRunItemResponse = syncapi.CollectionRunItemResponse
type ListCollectionRunResultsResponse = syncapi.ReportPage[CollectionRunItemResponse]

type ListCollectionResultsResponse = syncapi.CollectionResultsResponse

type ScheduleSubmissionResponse struct {
	Status       syncapi.SubmissionStatus `json:"status"`
	RunID        *uuid.UUID               `json:"runId"`
	AttemptCount int                      `json:"attemptCount"`
	StartedAt    time.Time                `json:"startedAt"`
	UpdatedAt    time.Time                `json:"updatedAt"`
	ErrorCode    *string                  `json:"errorCode"`
}

type ListScheduleSubmissionsResponse struct {
	Items      []ScheduleSubmissionResponse `json:"items"`
	Limit      int                          `json:"limit"`
	NextMarker string                       `json:"nextMarker,omitempty"`
	From       *time.Time                   `json:"from"`
	To         time.Time                    `json:"to"`
}

type RunRequestStatsItemResponse = syncapi.RunRequestStatsItemResponse
type GetRunRequestStatsResponse = syncapi.RequestStatsReport[[]RunRequestStatsItemResponse]

type CollectionRunStatus struct {
	RunID                  string     `json:"runId"`
	ConfiguredProjectCount int64      `json:"configuredProjectCount"`
	Status                 string     `json:"status"`
	StartedAt              time.Time  `json:"startedAt"`
	FinishedAt             *time.Time `json:"finishedAt,omitempty"`
	PendingCount           int64      `json:"pendingCount"`
	CollectingCount        int64      `json:"collectingCount"`
	CompleteCount          int64      `json:"completeCount"`
	PartialCount           int64      `json:"partialCount"`
	InaccessibleCount      int64      `json:"inaccessibleCount"`
	FailedCount            int64      `json:"failedCount"`
}

func PublicRunStatus(run CollectionRunSummaryResponse) CollectionRunStatus {
	return CollectionRunStatus{
		RunID: run.RunID, ConfiguredProjectCount: run.ConfiguredProjectCount,
		Status: run.Status, StartedAt: run.StartedAt, FinishedAt: run.FinishedAt,
		PendingCount: run.PendingCount, CollectingCount: run.CollectingCount,
		CompleteCount: run.CompleteCount, PartialCount: run.PartialCount,
		InaccessibleCount: run.InaccessibleCount, FailedCount: run.FailedCount,
	}
}

type CollectionFailure struct {
	ProjectID    int64      `json:"projectId"`
	Status       string     `json:"status"`
	Phase        *string    `json:"phase"`
	AttemptCount int32      `json:"attemptCount"`
	FinishedAt   *time.Time `json:"finishedAt"`
	ErrorCode    string     `json:"errorCode,omitempty"`
}
