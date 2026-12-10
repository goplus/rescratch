// Package syncapi defines the task contract shared by the scheduler and Sync.
package syncapi

import "github.com/google/uuid"

const (
	RunsPath              = "/internal/v1/sync/runs"
	CollectionResultsPath = "/internal/v1/sync/collection-results"
)

type SubmitRequest struct {
	ClientRequestID string  `json:"clientRequestId"`
	ProjectIDs      []int64 `json:"projectIds"`
	Source          string  `json:"source"`
	ConfigSHA256    string  `json:"configSha256,omitempty"` // 原始清单字节摘要，非文件来源可省略。
}

type Run struct {
	RunID        uuid.UUID `json:"runId"`
	Status       string    `json:"status"`
	ProjectCount int       `json:"projectCount"`
	ResultsPath  string    `json:"resultsPath"`
}

// RunPath 返回指定 Sync 轮次的详情路径。
func RunPath(id uuid.UUID) string {
	return RunsPath + "/" + id.String()
}
