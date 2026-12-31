package schedulerclient

import (
	"context"
	"encoding/json"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// BatchSubmission 对应 #210 站点接口。Executor 的领取与上报继续使用原协议。
type BatchSubmission struct {
	Group     string           `json:"group"`
	Admission string           `json:"admission"`
	TaskType  string           `json:"task_type"`
	Items     []SubmissionItem `json:"items"`
}
type SubmissionItem struct {
	Key           string          `json:"work_key"`
	Payload       json.RawMessage `json:"payload"`
	EligibleAt    time.Time       `json:"eligible_at"`
	ExpectedValue int64           `json:"expected_value"`
}
type BatchReply struct {
	Group         string      `json:"group"`
	AcceptedCount *int        `json:"accepted_count"`
	Capacity      *int        `json:"remaining_capacity"`
	RetryMS       int64       `json:"retry_after_ms"`
	Items         []ItemReply `json:"items"`
}
type ItemReply struct {
	Key       string `json:"work_key"`
	ID        string `json:"task_id"`
	Status    string `json:"status"`
	Code      string `json:"code"`
	Retryable bool   `json:"retryable"`
}
type ResultPage struct {
	Items  []ResultItem `json:"items"`
	WaitMS int64        `json:"next_poll_after_ms"`
}
type ResultItem struct {
	ID       string          `json:"task_id"`
	Key      string          `json:"work_key"`
	Project  int64           `json:"project_id"`
	Mode     string          `json:"mode"`
	Status   api.TaskStatus  `json:"status"`
	Finished time.Time       `json:"finished_at"`
	Error    string          `json:"error_code"`
	Facts    json.RawMessage `json:"facts"`
}

func (c *Client) SubmitTasks(ctx context.Context, in BatchSubmission) (out BatchReply, err error) {
	err = c.call(ctx, api.TasksPath+":batchSubmit", in, &out)
	return
}
func (c *Client) PullResults(ctx context.Context, limit int) (out ResultPage, err error) {
	err = c.call(ctx, "/internal/v1/scheduler/results:pull", map[string]int{"limit": limit}, &out)
	return
}
func (c *Client) AckResults(ctx context.Context, ids []string) ([]ItemReply, error) {
	var out struct {
		Items []ItemReply `json:"items"`
	}
	err := c.call(ctx, "/internal/v1/scheduler/results:ack", map[string][]string{"task_ids": ids}, &out)
	return out.Items, err
}
