// Package schedulerapi 定义 Site、Scheduler Core 和 Executor 之间的传输契约。
package schedulerapi

import (
	"encoding/json"
	"errors"
	"time"
)

// ResourceVector 表示累计用量。缺键为未知，零为确认无消耗。
type ResourceVector map[string]int64

const (
	HTTPRequests  = "http_requests"  // 上游请求次数
	DownloadBytes = "download_bytes" // 累计下载字节数
	UploadBytes   = "upload_bytes"   // 累计上传字节数
	WorkerMS      = "worker_ms"      // Worker 累计工作毫秒数
)

// TaskType identifies a task understood by an Executor Handler. The scheduler
// treats the value as an opaque, versioned route while the Executor validates
// its payload and executes the corresponding operation.
type TaskType string

const (
	ProjectMetadata TaskType = "project.metadata"
	ProjectArchive  TaskType = "project.archive"
	CommentsPage    TaskType = "comments.page"
	AssetRepair     TaskType = "asset.repair"
)

func (t TaskType) Valid() bool {
	switch t {
	case ProjectMetadata, ProjectArchive, CommentsPage, AssetRepair:
		return true
	default:
		return false
	}
}

// Validate 检查外部可上报的累计量。执行位毫秒由 Core 内部计算。
func (v ResourceVector) Validate() error {
	for key, n := range v {
		switch key {
		case HTTPRequests, DownloadBytes, UploadBytes, WorkerMS:
		default:
			return errors.New("unknown scheduler resource")
		}
		if n < 0 {
			return errors.New("negative scheduler usage")
		}
	}
	return nil
}

// UnmarshalJSON 防止 JSON null 在解码到 int64 时静默变成 0。
func (v *ResourceVector) UnmarshalJSON(data []byte) error {
	var raw map[string]*int64
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	if raw == nil {
		*v = nil
		return nil
	}
	values := make(ResourceVector, len(raw))
	for key, n := range raw {
		if n == nil {
			return errors.New("omit unknown resource instead of sending null")
		}
		values[key] = *n
	}
	if err := values.Validate(); err != nil {
		return err
	}
	*v = values
	return nil
}

type TaskSpec struct {
	Submitter           string          `json:"submitter"`                       // 授权提交方
	WorkKey             string          `json:"work_key"`                        // 提交方内一次工作的稳定键
	DedupeKey           *string         `json:"dedupe_key,omitempty"`            // 允许共享时的业务键
	TaskType            string          `json:"task_type"`                       // 含版本的操作类型
	Group               string          `json:"group"`                           // 参与公平分配的组
	Payload             json.RawMessage `json:"payload"`                         // 已脱敏的不可变参数或引用
	ExpectedValue       int64           `json:"expected_value"`                  // 组内统一单位的预期收益
	EstimatedUsage      ResourceVector  `json:"estimated_usage,omitempty"`       // 预计累计消耗
	EstimatedDurationMS *int64          `json:"estimated_duration_ms,omitempty"` // 预计执行毫秒数，未知时省略
	EligibleAt          time.Time       `json:"eligible_at"`                     // 最早允许执行时间
	DueAt               *time.Time      `json:"due_at,omitempty"`                // 期望完成时间
	ExpiresAt           *time.Time      `json:"expires_at,omitempty"`            // 尚未派发时的失效时间
}

type TaskStatus string

const (
	TaskQueued    TaskStatus = "queued"
	TaskLeased    TaskStatus = "leased"
	TaskRunning   TaskStatus = "running"
	TaskSucceeded TaskStatus = "succeeded"
	TaskFailed    TaskStatus = "failed"
	TaskCancelled TaskStatus = "cancelled"
	TaskExpired   TaskStatus = "expired"
)

type TaskRef struct {
	TaskID  string `json:"task_id"`  // 全局任务编号
	WorkKey string `json:"work_key"` // 本次提交的原键
	Reused  bool   `json:"reused"`   // 是否复用已登记任务
}

// TaskResult 由任务查询与终态事件共享，缺测的维度不得填零。
type TaskResult struct {
	ActualUsage      ResourceVector  `json:"actual_usage,omitempty"`       // 所有已执行尝试的累计消耗，含重试
	ActualDurationMS *int64          `json:"actual_duration_ms,omitempty"` // 最终成功一次的执行毫秒数，排除排队和退避，未成功或缺测时为空
	ResultRef        string          `json:"result_ref,omitempty"`         // 逐项结果的不可变引用
	ErrorCode        string          `json:"error_code,omitempty"`         // 失败原因
	Facts            json.RawMessage `json:"facts,omitempty"`              // 由提交方解释的结果摘要
}

// ValueFeedback is produced by the submitting application's value model after
// it has inspected the immutable Executor result. Core stores it for audit and
// estimator feedback. Executor never calculates this business-specific value.
type ValueFeedback struct {
	TaskID       string          `json:"task_id"`
	AttemptID    string          `json:"attempt_id"`
	ActualValue  int64           `json:"actual_value"`
	ValueUnit    string          `json:"value_unit"`
	ModelVersion string          `json:"model_version"`
	Components   json.RawMessage `json:"components,omitempty"`
}

type TaskSnapshot struct {
	TaskID     string     `json:"task_id"`               // 已受理的任务
	Status     TaskStatus `json:"status"`                // 当前任务状态
	OccurredAt *time.Time `json:"occurred_at,omitempty"` // 终态发生时间，未结束时为空
	TaskResult
}

type Event struct {
	EventID    string     `json:"event_id"`              // 重放时不变的事件编号
	EventType  string     `json:"event_type"`            // 任务、执行或资源事件类型
	TaskID     string     `json:"task_id,omitempty"`     // 关联任务，节点事件可空
	TaskStatus TaskStatus `json:"task_status,omitempty"` // 任务状态，区别于单次尝试状态
	OccurredAt time.Time  `json:"occurred_at"`           // 原始事件发生时间
	TaskResult
}
