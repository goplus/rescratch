package run

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
)

// CollectionRunStatus 表示一轮固定清单采集的运行状态。
type CollectionRunStatus string

const (
	CollectionRunStatusRunning   CollectionRunStatus = "running"   // 正在运行。
	CollectionRunStatusSucceeded CollectionRunStatus = "succeeded" // 本轮全部项目已处理完，不表示全部成功。
	CollectionRunStatusFailed    CollectionRunStatus = "failed"    // 运行发生系统级失败。
	CollectionRunStatusCancelled CollectionRunStatus = "cancelled" // 本轮被取消。
)

// CollectionRun 对应 sync.collection_runs，主键为 RunID。
type CollectionRun struct {
	RequestedBy            *string // 提交方身份，旧轮次为空。
	ClientRequestID        *string
	RequestSHA256          *string             // 任务请求摘要。
	RunID                  uuid.UUID           // 本轮运行 ID。
	ConfigPath             string              // 固定样本配置文件路径。
	ConfigSHA256           *string             // 固定清单的原始字节摘要，无文件来源时为空。
	ConfiguredProjectCount int32               // 本轮计划处理的项目数。
	Status                 CollectionRunStatus // 当前运行状态。
	StartedAt              time.Time           // 本轮开始时间。
	FinishedAt             *time.Time          // 本轮结束时间，未结束时为空。
	RequestedRPS           float64             // 本轮初始全局请求速率，所有 Worker 共用。
	WorkerCount            int32               // 本轮 Worker 并发数。
	ThrottleCount          int32               // 主动降速次数。
	PauseCount             int32               // 主动暂停次数。
	ControlEvents          []ControlEvent      // JSONB 控制事件，入库时初始化为空数组。
	Notes                  *string             // 可选运行备注。
}

// ControlAction 表示限速控制动作。
type ControlAction string

const (
	ControlActionThrottle ControlAction = "throttle" // 降低请求速率。
	ControlActionPause    ControlAction = "pause"    // 暂停请求。
	ControlActionResume   ControlAction = "resume"   // 恢复请求。
)

// ControlEvent 定义 control_events JSONB 内部格式，沿用设计文档的 snake_case 键。
type ControlEvent struct {
	At          time.Time     `json:"at"`                  // 动作发生时间。
	Action      ControlAction `json:"action"`              // 控制动作。
	Reason      string        `json:"reason"`              // 触发原因。
	PreviousRPS float64       `json:"previous_rps"`        // 调整前请求速率。
	NewRPS      float64       `json:"new_rps"`             // 调整后请求速率，暂停时为 0。
	ResumeAt    *time.Time    `json:"resume_at,omitempty"` // 上游允许恢复请求的时间，仅暂停事件填写。
}

// CollectionRunResult 对应 collection_run_results，复合主键为 RunID、ProjectID。
// ProjectID 无 projects 外键，允许为尚未成功收录的样本记录 404 或失败。
type CollectionRunResult struct {
	LastFailureReason *string          // 归档重试耗尽时的最后一次失败原因。
	PublicationID     *string          // Git Server 的外部发布引用。
	ReceiptJSON       *json.RawMessage // 任务结算时保存的发布回执，旧记录或未取得回执时为空。
	Phase             *string          // 采集阶段，旧结果为空。
	StageStats        *json.RawMessage // 已提交的操作与等待样本。
	RetrySince        *time.Time       // 当前作品级退避的起点。
	RetryAfter        *time.Time       // 任务级失败后的到期重领时间，为空表示可以立即领取。
	PhaseUpdatedAt    *time.Time       // 最近一次领取任务或进入执行阶段的时间，旧记录为空。
	RepoID            *string
	CommitID          *string
	RunID             uuid.UUID                         // 所属运行。
	ProjectID         int64                             // Scratch 项目 ID。
	Status            archiveapi.CollectionResultStatus // 本轮任务状态。
	ObservationID     *int64                            // 关联观察 ID，可为空。
	VersionID         *string                           // 本轮有效源码版本，可为空。
	MissingAssetCount int32                             // 本轮确认缺件数，pending 时 0 仅为默认值。
	MissingAssets     []archiveapi.MissingAsset         // JSONB 缺件快照，后续补齐不得改写历史终态。
	AttemptCount      int32                             // 已开始的项目处理次数，首次领取后为 1。
	ErrorCode         *string                           // 终态失败原因码。
	StartedAt         *time.Time                        // 开始处理时间。
	FinishedAt        *time.Time                        // 到达终态的时间。
}

// EndpointKind 表示上游接口类型，与 HTTP 重试记录和响应时间统计对应。
type EndpointKind string

const (
	EndpointMetadata    EndpointKind = "metadata"     // 项目元数据接口。
	EndpointProjectFile EndpointKind = "project_file" // 项目源码下载接口。
	EndpointAsset       EndpointKind = "asset"        // 主要素材 CDN。
	EndpointAssetBackup EndpointKind = "asset_backup" // 备用素材 CDN。
	EndpointThumbnail   EndpointKind = "thumbnail"    // 项目缩略图接口。
)

// RequestAttempt 对应 request_attempts，每个实际上游 HTTP 请求新增一条。
// 不得在 TargetIdentifier、ErrorCode 等字段保存 token 或带 token 的 URL。
type RequestAttempt struct {
	RequestID        int64        // 内部请求流水号，主键。
	RunID            uuid.UUID    // 所属运行。
	ProjectID        int64        // 目标项目 ID，不要求已在 projects 中存在。
	EndpointKind     EndpointKind // 上游接口分类。
	TargetIdentifier string       // 脱敏目标，例如 project:1444034134。
	RequestedAt      time.Time    // 请求发起时间。
	FirstByteMS      *int64       // 首字节耗时（毫秒），未知时为空。
	DurationMS       int64        // 请求总耗时（毫秒）。
	HTTPStatus       *int16       // HTTP 状态码，网络错误时可为空。
	ResponseBytes    *int64       // 响应字节数，未知时为空。
	RetryNumber      int32        // HTTP 重试序号，首次请求为 0。
	ErrorCode        *string      // 超时、限流等原因码。
	CacheStatus      *string      // 可观测到的 CDN 缓存状态。
	Succeeded        bool         // 本次请求是否成功。
}
