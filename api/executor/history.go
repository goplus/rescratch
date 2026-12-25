package executor

import (
	"encoding/json"
	"errors"
	"net/url"
	"strings"
	"time"
)

// ServiceURL validates a private HTTP origin before a caller sends a token.
func ServiceURL(raw string) (*url.URL, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Hostname() == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("invalid private service URL")
	}
	if u.Scheme != "https" && u.Scheme != "http" {
		return nil, errors.New("a private service requires HTTP or HTTPS")
	}
	return u, nil
}

func validHistoryToken(token string) bool {
	return len(token) >= 16 && len(token) <= 4096 && !strings.ContainsAny(token, " \t\r\n")
}

func ValidHistoryToken(token string) bool { return validHistoryToken(token) }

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

type MissingAsset struct {
	MD5Ext string `json:"md5ext"`
	Reason string `json:"reason"`
}

// CollectionRunItemResponse 供读取方解析当轮的结果。服务端直接返回已保存的回执 JSON。
type CollectionRunItemResponse struct {
	ProjectID         int64                    `json:"projectId"`
	Status            string                   `json:"status"`
	VersionID         string                   `json:"versionId,omitempty"`
	MissingAssetCount int32                    `json:"missingAssetCount"`
	MissingAssets     []MissingAsset           `json:"missingAssets"`
	Phase             *string                  `json:"phase"`
	Receipt           json.RawMessage          `json:"receipt,omitempty"`
	AttemptCount      int32                    `json:"attemptCount"`
	ErrorCode         string                   `json:"errorCode,omitempty"`
	StartedAt         *time.Time               `json:"startedAt,omitempty"`
	FinishedAt        *time.Time               `json:"finishedAt,omitempty"`
	RelatedCollection *RelatedCollectionReport `json:"relatedCollection,omitempty"`
}

type RelatedCollectionReport struct {
	Author   AuthorCollectionReport  `json:"author"`
	Comments CommentCollectionReport `json:"comments"`
}

type AuthorCollectionReport struct {
	UserID int64  `json:"userId,omitempty"`
	Avatar string `json:"avatar"`
	Save   string `json:"save"`
}

type CommentCollectionReport struct {
	Roots    CommentPageCounts          `json:"roots"`
	Complete bool                       `json:"complete"`
	Failures []CommentCollectionFailure `json:"failures,omitempty"`
}

type CommentPageCounts struct {
	Read      int `json:"read"`
	Added     int `json:"added"`
	Duplicate int `json:"duplicate"`
	Skipped   int `json:"skipped"`
}

type CommentCollectionFailure struct {
	Stage  string `json:"stage"`
	Reason string `json:"reason"`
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

type RequestStatsReport[Items any] struct {
	RunID string `json:"runId"`
	Items Items  `json:"items"`
}

// ReportCursor 是不透明分页标记编码前的内容。校验和查询由各端实现。
type ReportCursor struct {
	Version  int        `json:"v"`
	Resource string     `json:"resource"`
	RunID    string     `json:"runId,omitempty"`
	Status   string     `json:"status,omitempty"`
	At       *time.Time `json:"at,omitempty"`
	BeforeID string     `json:"beforeId,omitempty"`
	AfterID  int64      `json:"afterId,omitempty"`
}

type ReportPage[T any] struct {
	Items      []T    `json:"items"`
	Limit      int    `json:"limit"`
	NextMarker string `json:"nextMarker,omitempty"`
}

type CollectionResultCounts struct {
	Complete     int64 `json:"complete"`
	Partial      int64 `json:"partial"`
	Inaccessible int64 `json:"inaccessible"`
	Failed       int64 `json:"failed"`
}

type FinishedCollectionResult struct {
	RunID        string    `json:"runId"`
	ProjectID    int64     `json:"projectId"`
	Status       string    `json:"status"`
	Phase        *string   `json:"phase"`
	AttemptCount int32     `json:"attemptCount"`
	FinishedAt   time.Time `json:"finishedAt"`
	ErrorCode    string    `json:"errorCode,omitempty"`
}

type CollectionResultsResponse struct {
	From   time.Time              `json:"from"`
	To     time.Time              `json:"to"`
	Counts CollectionResultCounts `json:"counts"`
	ReportPage[FinishedCollectionResult]
}
