// Package schedulerapi 定义 Site、Scheduler Core 和 Executor 之间的传输契约。
package schedulerapi

import (
	"encoding/json"
	"errors"
	"strings"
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

// TaskType 标识采集操作。Core 按类型路由，执行器负责解释和校验任务参数。
type TaskType string

const (
	ProjectMetadata TaskType = "scratch.project.metadata.v1" // 检查作品元数据和指标
	ProjectArchive  TaskType = "scratch.project.archive.v1"  // 归档指定版本的源码和素材
	CommentsPage    TaskType = "scratch.comments.page.v1"    // 拉取一页主评论
	AssetCollect    TaskType = "scratch.asset.collect.v2"
	AssetRepair     TaskType = "scratch.asset.repair.v1" // 补齐并校验指定素材
)

// Valid 只检查当前采集执行器支持的类型，Core 仍允许提交方定义其他任务类型。
func (t TaskType) Valid() bool {
	switch t {
	case ProjectMetadata, ProjectArchive, CommentsPage, AssetRepair, AssetCollect:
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
	TaskReady     TaskStatus = "ready" // 仅兼容历史事件，新任务直接从 queued 进入 leased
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

// MaxValueComponentsBytes 限制单份收益明细经 json.Marshal 编码后的字节数。
const MaxValueComponentsBytes = 64 << 10

// ValueFeedback 约定提交方根据执行结果计算的收益。当前仅定义数据格式，
// Core 尚未接入反馈存储，任务完成和资源结算无需等待业务评分。
type ValueFeedback struct {
	TaskID       string          `json:"task_id"`              // 关联的任务编号
	AttemptID    string          `json:"attempt_id"`           // 产出该结果的执行尝试编号
	ActualValue  int64           `json:"actual_value"`         // 本次执行带来的实际收益
	ValueUnit    string          `json:"value_unit"`           // 收益单位，例如新增评论条数
	ModelVersion string          `json:"model_version"`        // 计算收益时使用的模型版本
	Components   json.RawMessage `json:"components,omitempty"` // 可选的收益明细，由提交方解释
}

// Validate 同时用于校验直接构造的反馈和从 JSON 解码的反馈。
func (f ValueFeedback) Validate() error {
	if strings.TrimSpace(f.TaskID) == "" || strings.TrimSpace(f.AttemptID) == "" {
		return errors.New("value feedback requires task_id and attempt_id")
	}
	if f.ActualValue < 0 {
		return errors.New("actual_value must be non-negative")
	}
	if strings.TrimSpace(f.ValueUnit) == "" || strings.TrimSpace(f.ModelVersion) == "" {
		return errors.New("value feedback requires value_unit and model_version")
	}
	if len(f.Components) > 0 {
		// RawMessage 在传输时会压缩空白，并转义 <、>、& 等字符。
		encoded, err := json.Marshal(f.Components)
		if err != nil {
			return errors.New("invalid value feedback components")
		}
		if len(encoded) > MaxValueComponentsBytes {
			return errors.New("value feedback components exceed 64 KiB")
		}
	}
	return nil
}

// MarshalJSON 避免调用方跳过 Validate 后发送接收方无法解码的反馈。
func (f ValueFeedback) MarshalJSON() ([]byte, error) {
	if err := f.Validate(); err != nil {
		return nil, err
	}
	type plain ValueFeedback
	return json.Marshal(plain(f))
}

// feedbackField 让解码器按结构体标签匹配字段，拒绝同一字段的第二次赋值。
// 只检查反馈契约的顶层字段，明细内部的格式仍由提交方定义。
type feedbackField[T any] struct {
	value T
	seen  bool
}

func (field *feedbackField[T]) UnmarshalJSON(data []byte) error {
	if field.seen {
		return errors.New("duplicate value feedback field")
	}
	field.seen = true
	return json.Unmarshal(data, &field.value)
}

// UnmarshalJSON 区分明确上报的零收益与缺失或为 null 的收益。
func (f *ValueFeedback) UnmarshalJSON(data []byte) error {
	var input struct {
		TaskID       feedbackField[string]          `json:"task_id"`
		AttemptID    feedbackField[string]          `json:"attempt_id"`
		ActualValue  feedbackField[*int64]          `json:"actual_value"`
		ValueUnit    feedbackField[string]          `json:"value_unit"`
		ModelVersion feedbackField[string]          `json:"model_version"`
		Components   feedbackField[json.RawMessage] `json:"components"`
	}
	if err := json.Unmarshal(data, &input); err != nil {
		return err
	}
	if input.ActualValue.value == nil {
		return errors.New("value feedback requires actual_value")
	}
	next := ValueFeedback{
		TaskID:       input.TaskID.value,
		AttemptID:    input.AttemptID.value,
		ActualValue:  *input.ActualValue.value,
		ValueUnit:    input.ValueUnit.value,
		ModelVersion: input.ModelVersion.value,
		Components:   input.Components.value,
	}
	if err := next.Validate(); err != nil {
		return err
	}
	*f = next
	return nil
}

type TaskSnapshot struct {
	TaskID     string          `json:"task_id"`               // 已受理的任务
	WorkKey    string          `json:"work_key,omitempty"`    // 提交方的稳定工作键
	TaskType   string          `json:"task_type,omitempty"`   // 原任务类型
	Group      string          `json:"group,omitempty"`       // 原调度组
	Payload    json.RawMessage `json:"payload,omitempty"`     // 原任务参数，供 Discovery 核对作品编号
	Status     TaskStatus      `json:"status"`                // 当前任务状态
	OccurredAt *time.Time      `json:"occurred_at,omitempty"` // 终态发生时间，未结束时为空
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
