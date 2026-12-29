package discovery

import (
	"fmt"
	"math"
	"strings"
	"time"
)

// Usage 的 nil 维度表示缺测；指向 0 表示确认未消耗。执行耗时单独记录。
type Usage struct {
	HTTPRequests  *RequestCount `json:"HTTPRequests"`  // HTTP 请求次数，缺测时为空
	DownloadBytes *ByteCount    `json:"DownloadBytes"` // 下载字节数，缺测时为空
	UploadBytes   *ByteCount    `json:"UploadBytes"`   // 上传字节数，缺测时为空
	WorkerMS      *Milliseconds `json:"WorkerMS"`      // 各 Worker 的累计工作毫秒数，缺测时为空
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
	Submitter           Submitter     // 提交方标识，限定工作键的唯一范围
	WorkKey             WorkKey       // 同一工作重发时保持不变的键
	DedupeKey           *DedupeKey    // 允许跨任务复用结果时使用的业务键，空表示不共享
	TaskType            TaskType      // 包含版本号的操作类型
	Group               Group         // 调度组，须与任务类型匹配
	Payload             Payload       // 与任务类型对应的不可变执行参数
	ExpectedValue       ExpectedValue // 按组内统一单位折算的预期收益
	EstimatedUsage      Usage         // 本单预计消耗，提交时四维必须齐全
	EstimatedDurationMS *Milliseconds // 预计执行毫秒数，样本不足时为空
	EligibleAt          time.Time     // 最早允许执行的时间
	DueAt               *time.Time    // 期望完成时间，无期限要求时为空
	ExpiresAt           *time.Time    // 任务失效时间，空表示不设失效时间
}

// Payload 只允许已定义的任务参数；不承载外部任意 JSON。
type Payload interface{ taskType() TaskType }

type MetadataPayload struct {
	CollectAvatar bool         `json:",omitempty"`
	Range         *IDRange     // 与 ProjectIDs 二选一；只有批量任务使用范围。
	ProjectIDs    []ProjectID  // 按升序去重的作品 ID，复访时仅含一个作品
	RecoveryRef   *RecoveryRef // 仅补存时复用的结果引用，重新获取时为空
}

func (MetadataPayload) taskType() TaskType { return TaskMetadata }

type ArchivePayload struct {
	ProjectID   ProjectID    // 待归档的作品 ID
	VersionKey  VersionKey   // 已知版本指纹或 obs:<观察引用>。
	RecoveryRef *RecoveryRef // 可复用的归档结果引用，重新获取时为空
}

func (ArchivePayload) taskType() TaskType { return TaskArchive }

type CommentsPayload struct {
	ProjectID       ProjectID     // 所属作品 ID
	Stream          CommentStream // 评论流类型，当前仅支持主评论
	Cursor          *Cursor       // 本页读取位置，首页为空
	PageSize        Count         // 单页主评论数，固定为 40
	StopAtCommentID *CommentID    // 增量读取的旧边界，首次采集时为空
	RecoveryRef     *RecoveryRef  // 可复用的评论页引用，重新获取时为空
}

func (CommentsPayload) taskType() TaskType { return TaskComments }

type RepairPayload struct {
	ProjectID   ProjectID    // 引用缺失素材的作品 ID
	VersionKey  VersionKey   // 缺失素材所属的版本标识
	AssetMD5Ext AssetMD5Ext  // 待修复文件的 MD5 和扩展名
	RecoveryRef *RecoveryRef // 可复用的文件引用，重新获取时为空
}

func (AvatarPayload) taskType() TaskType { return TaskRepair }
func (p AvatarPayload) Valid() bool {
	return p.ProjectID > 0 && p.UserID > 0 && strings.TrimSpace(p.Username) != ""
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
			if id <= 0 || id == math.MaxInt64 || (i > 0 && p.ProjectIDs[i-1] >= id) {
				return fmt.Errorf("project IDs must be positive, below MaxInt64, sorted and unique")
			}
		}
		if s.Group == GroupRefresh && (p.Range != nil || len(p.ProjectIDs) > 5000 || len(p.ProjectIDs) > 1 && (p.RecoveryRef != nil || !strings.HasPrefix(string(s.WorkKey), "batch/"))) {
			return fmt.Errorf("invalid refresh membership")
		}
	case BatchPayload:
		if !strings.HasPrefix(string(s.WorkKey), "batch/") || len(p.Members) == 0 {
			return ErrConflict
		}
		for _, m := range p.Members {
			if _, nested := m.Payload.(BatchPayload); nested || m.Group != s.Group || m.Validate() != nil {
				return ErrConflict
			}
		}
	case ArchivePayload:
		if p.ProjectID <= 0 || p.VersionKey == "" {
			return fmt.Errorf("invalid archive payload")
		}
	case CommentsPayload:
		if p.ProjectID <= 0 || p.Stream != RootComments || p.PageSize != 40 || (p.StopAtCommentID != nil && *p.StopAtCommentID <= 0) {
			return fmt.Errorf("invalid comments payload")
		}
	case AvatarPayload:
		if !p.Valid() {
			return fmt.Errorf("invalid avatar payload")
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
	Formula RuleVersion    // 收益计算规则版本
	Unit    ValueUnit      // 调度组内的收益计量单位
	Scale   ValueScale     // 收益转为整数时的放大倍数
	AsOf    time.Time      // 估值时点，不使用此后收到的结果
	Inputs  EstimateInputs // 复算该单收益和用量所需的输入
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
	Follow       *FollowHistory // 复访或复扫原单的分档与平滑依据，首扫为空
	OriginKey    WorkKey        // 补查所属的原始批次工作键，首扫时为空
	RetryRound   RetryRound     // 本单补查轮次，原始批次为 0
	Objects      Count          // 本单作品 ID 数
	Accessible   Count          // 样本中去重后的可访问作品数
	Inaccessible Count          // 样本中去重后的不可访问作品数
	HitRate      Probability    // 本单采用的命中率，取值为 0 到 1
	Source       SampleSource   // 命中率来自历史样本或冷启动配置
	WindowStart  *time.Time     // 用量统计窗口起点，含该时刻
	WindowEnd    *time.Time     // 用量统计窗口终点，不含该时刻
	Usage        UsageEstimate  // 各维用量的估算依据和最终值
	BatchKeys    []WorkKey      // 计算命中率的原始批次工作键，最多五批
	Concurrency  Count          // 执行并发数，未知时为 0
	Duration     DurationBasis  // 生成原单时的耗时依据
}

func (ScanEstimateInputs) estimateInputs() {}

type DurationBasis struct {
	WindowStart time.Time     // 历史任务完成时间下界，含该时刻
	WindowEnd   time.Time     // 历史任务完成时间上界，不含该时刻
	TaskType    TaskType      // 耗时样本的任务类型
	Group       Group         // 仅采用同组样本
	Mode        ExecutionMode // 仅补存和重新获取分别估时
	Objects     Count         // 本次提交的作品数
	Bucket      *int          // 首扫和复扫的批量档，单作品复访不分档
	Concurrency *Count        // 批量任务的执行并发数，未知或不适用时为空
	Samples     Count         // 满足条件的成功任务数
	MedianMS    *Milliseconds // 耗时中位数向上取整到毫秒，样本不足时为空
	Omitted     string        // 省略耗时预测的原因，有预测时为空
}

type ExecutionMode string

const ExecutionFetch ExecutionMode = "fetch"

type UsageScenario string

const ScenarioInitial UsageScenario = "initial"

type UsageEstimate struct {
	Formula        RuleVersion   `json:"Formula"`        // 用量估算规则版本
	Group          Group         `json:"Group"`          // 用量样本所属的调度组
	Scenario       UsageScenario `json:"Scenario"`       // 区分首次采集等业务场景
	ExecutionMode  ExecutionMode `json:"ExecutionMode"`  // 重新获取与仅补存分别取样
	Objects        Count         `json:"Objects"`        // 本单用于换算用量的对象数
	WindowStart    time.Time     `json:"WindowStart"`    // 用量统计窗口起点，含该时刻
	WindowEnd      time.Time     `json:"WindowEnd"`      // 用量统计窗口终点，不含该时刻
	MinimumSamples Count         `json:"MinimumSamples"` // 每个维度独立采用历史值所需的最少样本数
	Values         Usage         `json:"Values"`         // 四维最终估计值，保留与原单一致的估算依据。
	RequestsPerID  *RequestCount `json:"RequestsPerID"`  // 每个作品的计划请求次数，首扫为 1，仅补存为 0
	HTTPRequests   *UsageBasis   `json:"HTTPRequests"`   // 请求次数的计算依据
	DownloadBytes  *UsageBasis   `json:"DownloadBytes"`  // 下载字节数的估算依据
	UploadBytes    *UsageBasis   `json:"UploadBytes"`    // 上传字节数的估算依据
	WorkerMS       *UsageBasis   `json:"WorkerMS"`       // 累计 Worker 毫秒数的估算依据
	DefaultConfig  *UsageDefault `json:"DefaultConfig"`  // 实际采用的默认用量快照，未回退时为空
}

type UsageBasisKind string

const BasisPlanCount UsageBasisKind = "plan_count"

type UsageBasis struct {
	Basis       *UsageBasisKind `json:"Basis"`       // 可直接计算用量时采用的规则
	Source      *SampleSource   `json:"Source"`      // 历史或默认样本来源，直接计算时为空
	SampleCount Count           `json:"SampleCount"` // 该维度具有实测值的任务数
}

type UsageDefault struct {
	Version     RuleVersion `json:"Version"`     // 默认用量配置版本
	TaskType    TaskType    `json:"TaskType"`    // 默认值适用的任务类型
	BaseObjects Count       `json:"BaseObjects"` // 基准用量对应的对象数，首扫按一个作品计
	Multiplier  Count       `json:"Multiplier"`  // 本单换算基准用量的倍数
	Usage       Usage       `json:"Usage"`       // 基准规模下的四维用量
}
