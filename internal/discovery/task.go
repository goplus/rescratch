package discovery

import (
	"fmt"
	"time"
)

// Usage 的 nil 维度表示缺测；指向 0 表示确认未消耗。累计 Worker 毫秒不是执行耗时。
type Usage struct {
	HTTPRequests  *RequestCount
	DownloadBytes *ByteCount
	UploadBytes   *ByteCount
	WorkerMS      *Milliseconds
}

func (u Usage) Validate() error {
	if (u.HTTPRequests != nil && *u.HTTPRequests < 0) ||
		(u.DownloadBytes != nil && *u.DownloadBytes < 0) ||
		(u.UploadBytes != nil && *u.UploadBytes < 0) ||
		(u.WorkerMS != nil && *u.WorkerMS < 0) {
		return fmt.Errorf("resource usage cannot be negative")
	}
	return nil
}

func (u Usage) Complete() bool {
	return u.HTTPRequests != nil && u.DownloadBytes != nil && u.UploadBytes != nil && u.WorkerMS != nil
}

type TaskSpec struct {
	Submitter           Submitter
	WorkKey             WorkKey
	DedupeKey           *DedupeKey
	TaskType            TaskType
	Group               Group
	Payload             Payload
	ExpectedValue       ExpectedValue
	EstimatedUsage      Usage
	EstimatedDurationMS *Milliseconds
	EligibleAt          time.Time
	DueAt               *time.Time
	ExpiresAt           *time.Time
}

// Payload 只允许已定义的任务参数；不承载外部任意 JSON。
type Payload interface{ taskType() TaskType }

type MetadataPayload struct {
	Range       *IDRange // 与 ProjectIDs 二选一；只有批量任务使用范围。
	ProjectIDs  []ProjectID
	RecoveryRef *RecoveryRef
}

func (MetadataPayload) taskType() TaskType { return TaskMetadata }

type ArchivePayload struct {
	ProjectID   ProjectID
	VersionKey  VersionKey // 已知版本指纹或 obs:<观察引用>。
	RecoveryRef *RecoveryRef
}

func (ArchivePayload) taskType() TaskType { return TaskArchive }

type CommentsPayload struct {
	ProjectID       ProjectID
	Stream          CommentStream
	Cursor          *Cursor
	PageSize        Count
	StopAtCommentID *CommentID
	RecoveryRef     *RecoveryRef
}

func (CommentsPayload) taskType() TaskType { return TaskComments }

type RepairPayload struct {
	ProjectID   ProjectID
	VersionKey  VersionKey
	AssetMD5Ext AssetMD5Ext
	RecoveryRef *RecoveryRef
}

func (RepairPayload) taskType() TaskType { return TaskRepair }

func (s TaskSpec) Validate() error {
	if s.Submitter == "" || s.WorkKey == "" {
		return fmt.Errorf("submitter and work key are required")
	}
	taskType, ok := s.Group.TaskType()
	if !ok || taskType != s.TaskType || s.Payload == nil {
		return fmt.Errorf("invalid task binding")
	}
	// 值类型避免带有 nil 指针的接口绕过参数校验。
	switch p := s.Payload.(type) {
	case MetadataPayload:
		if (p.Range == nil) == (len(p.ProjectIDs) == 0) {
			return fmt.Errorf("metadata requires a range or project IDs")
		}
		if p.Range != nil {
			if err := p.Range.Validate(); err != nil {
				return err
			}
		}
		for i, id := range p.ProjectIDs {
			if id <= 0 || (i > 0 && p.ProjectIDs[i-1] >= id) {
				return fmt.Errorf("project IDs must be positive, sorted and unique")
			}
		}
		if s.Group == GroupRefresh && (p.Range != nil || len(p.ProjectIDs) != 1) {
			return fmt.Errorf("refresh requires one project ID")
		}
	case ArchivePayload:
		if p.ProjectID <= 0 || p.VersionKey == "" {
			return fmt.Errorf("invalid archive payload")
		}
	case CommentsPayload:
		if p.ProjectID <= 0 || p.Stream != RootComments || p.PageSize != 40 || (p.StopAtCommentID != nil && *p.StopAtCommentID <= 0) {
			return fmt.Errorf("invalid comments payload")
		}
	case RepairPayload:
		if p.ProjectID <= 0 || p.VersionKey == "" || p.AssetMD5Ext == "" {
			return fmt.Errorf("invalid repair payload")
		}
	default:
		return fmt.Errorf("task payload must be a value")
	}
	if s.Payload.taskType() != s.TaskType {
		return fmt.Errorf("payload does not match task type")
	}
	if s.ExpectedValue < 0 || !s.EstimatedUsage.Complete() {
		return fmt.Errorf("expected value and complete estimated usage are required")
	}
	if err := s.EstimatedUsage.Validate(); err != nil {
		return err
	}
	if s.EstimatedDurationMS != nil && *s.EstimatedDurationMS <= 0 {
		return fmt.Errorf("estimated duration must be positive or absent")
	}
	if s.EligibleAt.IsZero() || (s.DueAt != nil && s.DueAt.Before(s.EligibleAt)) || (s.ExpiresAt != nil && !s.ExpiresAt.After(s.EligibleAt)) {
		return fmt.Errorf("invalid task schedule")
	}
	return nil
}

// Estimate 保存新单的估值依据，重发时不重新计算。
type Estimate struct {
	Formula RuleVersion
	Unit    ValueUnit
	Scale   ValueScale
	AsOf    time.Time
	Inputs  EstimateInputs
}

type ValueUnit string

const (
	UnitIndex           ValueUnit = "index"
	UnitCompleteVersion ValueUnit = "complete_version"
	UnitVerifiedAsset   ValueUnit = "verified_asset"
)

type EstimateInputs interface{ estimateInputs() }

type SampleSource string

const (
	SourceHistory   SampleSource = "history"
	SourceColdStart SampleSource = "cold_start"
	SourceDefault   SampleSource = "default"
	SourceBenchmark SampleSource = "benchmark"
)

type ScanEstimateInputs struct {
	OriginKey       WorkKey
	RetryRound      RetryRound
	Objects         Count
	Accessible      Count
	Inaccessible    Count
	HitRate         Probability
	Source          SampleSource
	WindowStart     *time.Time
	WindowEnd       *time.Time
	Usage           UsageEstimate
	BatchKeys       []WorkKey
	Concurrency     Count
	DurationSamples Count
}

func (ScanEstimateInputs) estimateInputs() {}

type ExecutionMode string

const ExecutionFetch ExecutionMode = "fetch"

type UsageScenario string

const ScenarioInitial UsageScenario = "initial"

type UsageEstimate struct {
	Formula        RuleVersion
	Group          Group
	Scenario       UsageScenario
	ExecutionMode  ExecutionMode
	Objects        Count
	WindowStart    time.Time
	WindowEnd      time.Time
	MinimumSamples Count
	Values         Usage // 四维最终估计值，保留与原单一致的估算依据。
	RequestsPerID  *RequestCount
	HTTPRequests   *UsageBasis
	DownloadBytes  *UsageBasis
	UploadBytes    *UsageBasis
	WorkerMS       *UsageBasis
	DefaultConfig  *UsageDefault
}

type UsageBasisKind string

const BasisPlanCount UsageBasisKind = "plan_count"

type UsageBasis struct {
	Basis       *UsageBasisKind
	Source      *SampleSource
	SampleCount Count
}

type UsageDefault struct {
	Version     RuleVersion
	TaskType    TaskType
	BaseObjects Count
	Multiplier  Count
	Usage       Usage
}
