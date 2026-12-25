package web

import (
	"time"

	historyapi "github.com/goplus/rescratch/api/history"
)

type CollectionControlEventResponse = historyapi.CollectionControlEventResponse
type CollectionRunSummaryResponse = historyapi.CollectionRunSummaryResponse
type ListCollectionRunsResponse = historyapi.ReportPage[CollectionRunSummaryResponse]

// Web 对外展示已知回执字段，Sync 的私有报告保留存入数据库时的 JSON。
type CollectionRunItemResponse = historyapi.CollectionRunItemResponse
type ListCollectionRunResultsResponse = historyapi.ReportPage[CollectionRunItemResponse]

type ListCollectionResultsResponse = historyapi.CollectionResultsResponse

type RunRequestStatsItemResponse = historyapi.RunRequestStatsItemResponse
type GetRunRequestStatsResponse = historyapi.RequestStatsReport[[]RunRequestStatsItemResponse]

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
