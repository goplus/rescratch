package web

import (
	"time"

	"github.com/goplus/rescratch/api/catalog"
)

// CollectionControlEventResponse 将内部控制事件转换为消费侧命名。
type CollectionControlEventResponse struct {
	At          *time.Time `json:"at,omitempty"`
	Action      string     `json:"action"`
	Reason      string     `json:"reason"`
	PreviousRPS *float64   `json:"previousRps,omitempty"`
	NewRPS      *float64   `json:"newRps,omitempty"`
}

// CollectionRunSummaryResponse 的项目状态计数来自逐项运行记录。
type CollectionRunSummaryResponse struct {
	RunID                  string                           `json:"runId"`
	ConfigSHA256           *string                          `json:"configSha256"`
	ConfiguredProjectCount int64                            `json:"configuredProjectCount"`
	Status                 string                           `json:"status"`
	StartedAt              time.Time                        `json:"startedAt"`
	FinishedAt             *time.Time                       `json:"finishedAt,omitempty"`
	PendingCount           int64                            `json:"pendingCount"`
	CollectingCount        int64                            `json:"collectingCount"`
	CompleteCount          int64                            `json:"completeCount"`
	PartialCount           int64                            `json:"partialCount"`
	InaccessibleCount      int64                            `json:"inaccessibleCount"`
	FailedCount            int64                            `json:"failedCount"`
	ThrottleCount          int64                            `json:"throttleCount"`
	PauseCount             int64                            `json:"pauseCount"`
	PhaseCounts            map[string]int64                 `json:"phaseCounts,omitempty"`
	ControlEvents          []CollectionControlEventResponse `json:"controlEvents"`
}

// ListCollectionRunsResponse 按开始时间、运行 ID 倒序分页。
type ListCollectionRunsResponse struct {
	Items      []CollectionRunSummaryResponse `json:"items"`
	Limit      int                            `json:"limit"`
	NextMarker string                         `json:"nextMarker,omitempty"`
}

// CollectionRunItemResponse 保留当轮缺件和失败原因，不读取当前完整性覆盖历史。
type CollectionRunItemResponse struct {
	ProjectID         int64                  `json:"projectId"`
	Status            string                 `json:"status"`
	VersionID         string                 `json:"versionId,omitempty"`
	MissingAssetCount int32                  `json:"missingAssetCount"`
	MissingAssets     []MissingAssetResponse `json:"missingAssets"`
	Phase             *string                `json:"phase"`
	Receipt           *catalog.Receipt       `json:"receipt,omitempty"`
	AttemptCount      int32                  `json:"attemptCount"`
	ErrorCode         string                 `json:"errorCode,omitempty"`
	StartedAt         *time.Time             `json:"startedAt,omitempty"`
	FinishedAt        *time.Time             `json:"finishedAt,omitempty"`
}

type ListCollectionRunResultsResponse struct {
	Items      []CollectionRunItemResponse `json:"items"`
	Limit      int                         `json:"limit"`
	NextMarker string                      `json:"nextMarker,omitempty"`
}

// RunRequestStatsItemResponse 的未知分位数显式返回 null，真实零保留。
type RunRequestStatsItemResponse struct {
	EndpointKind   string `json:"endpointKind"`
	RequestCount   int64  `json:"requestCount"`
	Status2xxCount int64  `json:"status2xxCount"`
	Status404Count int64  `json:"status404Count"`
	Status429Count int64  `json:"status429Count"`
	Status5xxCount int64  `json:"status5xxCount"`
	FirstByteP50Ms *int64 `json:"firstByteP50Ms"`
	FirstByteP95Ms *int64 `json:"firstByteP95Ms"`
	DurationP50Ms  *int64 `json:"durationP50Ms"`
	DurationP95Ms  *int64 `json:"durationP95Ms"`
	ResponseBytes  int64  `json:"responseBytes"`
	RetryCount     int64  `json:"retryCount"`
}

type GetRunRequestStatsResponse struct {
	RunID string                        `json:"runId"`
	Items []RunRequestStatsItemResponse `json:"items"`
}
