// Package model 定义 Scratch Mirror M1 的持久化数据模型。
//
// 结构体与 mirror 迁移中的表对应，db tag 表示列名，不绑定 ORM。
// SQL NULL 使用指针表示，时间统一使用 UTC；HTTP DTO 由接口层另行定义。
// 源码和素材字节保存在 Kodo，模型只保存索引、引用和历史。
package model

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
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
	RequestedBy            *string             `db:"requested_by"` // 提交方身份，旧轮次为空。
	ClientRequestID        *string             `db:"client_request_id"`
	RequestSHA256          *string             `db:"request_sha256"`           // 任务请求摘要。
	RunID                  uuid.UUID           `db:"run_id"`                   // 本轮运行 ID。
	ConfigPath             string              `db:"config_path"`              // 固定样本配置文件路径。
	ConfigSHA256           *string             `db:"config_sha256"`            // 固定清单的原始字节摘要，无文件来源时为空。
	ConfiguredProjectCount int32               `db:"configured_project_count"` // 本轮计划处理的项目数。
	Status                 CollectionRunStatus `db:"status"`                   // 当前运行状态。
	StartedAt              time.Time           `db:"started_at"`               // 本轮开始时间。
	FinishedAt             *time.Time          `db:"finished_at"`              // 本轮结束时间，未结束时为空。
	RequestedRPS           float64             `db:"requested_rps"`            // 本轮初始全局请求速率，所有 Worker 共用。
	WorkerCount            int32               `db:"worker_count"`             // 本轮 Worker 并发数。
	ThrottleCount          int32               `db:"throttle_count"`           // 主动降速次数。
	PauseCount             int32               `db:"pause_count"`              // 主动暂停次数。
	ControlEvents          []ControlEvent      `db:"control_events"`           // JSONB 控制事件，入库时初始化为空数组。
	Notes                  *string             `db:"notes"`                    // 可选运行备注。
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

// CollectionResultStatus 表示单项目在本轮中的任务状态。
type CollectionResultStatus string

const (
	CollectionResultPending      CollectionResultStatus = "pending"      // 等待领取。
	CollectionResultCollecting   CollectionResultStatus = "collecting"   // 正在采集。
	CollectionResultComplete     CollectionResultStatus = "complete"     // 源码和引用素材完整。
	CollectionResultPartial      CollectionResultStatus = "partial"      // 源码取得，存在已确认缺件或损坏素材。
	CollectionResultInaccessible CollectionResultStatus = "inaccessible" // 本轮元数据返回 404 或确认非公开。
	CollectionResultFailed       CollectionResultStatus = "failed"       // 重试后仍失败或无法确认缺件原因。
)

// CollectionRunResult 对应 collection_run_results，复合主键为 RunID、ProjectID。
// ProjectID 无 projects 外键，允许为尚未成功收录的样本记录 404 或失败。
type CollectionRunResult struct {
	LastFailureReason *string                `db:"last_failure_reason"` // 归档重试耗尽时的最后一次失败原因。
	PublicationID     *string                `db:"publication_id"`      // Git Server 的外部发布引用。
	ReceiptJSON       *json.RawMessage       `db:"receipt_json"`        // 任务结算时保存的发布回执，旧记录或未取得回执时为空。
	Phase             *string                `db:"phase"`               // 采集阶段，旧结果为空。
	StageStats        *json.RawMessage       `db:"stage_stats"`         // 已提交的操作与等待样本。
	RetrySince        *time.Time             `db:"retry_since"`         // 当前作品级退避的起点。
	RetryAfter        *time.Time             `db:"retry_after"`         // 任务级失败后的到期重领时间，为空表示可以立即领取。
	PhaseUpdatedAt    *time.Time             `db:"phase_updated_at"`    // 最近一次领取任务或进入执行阶段的时间，旧记录为空。
	RepoID            *string                `db:"repo_id"`
	CommitID          *string                `db:"commit_id"`
	RunID             uuid.UUID              `db:"run_id"`              // 所属运行。
	ProjectID         int64                  `db:"project_id"`          // Scratch 项目 ID。
	Status            CollectionResultStatus `db:"status"`              // 本轮任务状态。
	ObservationID     *int64                 `db:"observation_id"`      // 关联观察 ID，可为空。
	VersionID         *string                `db:"version_id"`          // 本轮有效源码版本，可为空。
	MissingAssetCount int32                  `db:"missing_asset_count"` // 本轮确认缺件数，pending 时 0 仅为默认值。
	MissingAssets     []MissingAsset         `db:"missing_assets"`      // JSONB 缺件快照，后续补齐不得改写历史终态。
	AttemptCount      int32                  `db:"attempt_count"`       // 已开始的项目处理次数，首次领取后为 1。
	ErrorCode         *string                `db:"error_code"`          // 终态失败原因码。
	StartedAt         *time.Time             `db:"started_at"`          // 开始处理时间。
	FinishedAt        *time.Time             `db:"finished_at"`         // 到达终态的时间。
}

// MissingAssetReason 表示缺件原因，与包含 ok 的 VersionAssetStatus 分开。
type MissingAssetReason string

const (
	MissingAssetReasonMissing MissingAssetReason = "missing"  // 已确认上游缺失。
	MissingAssetReasonBadHash MissingAssetReason = "bad_hash" // 下载内容 MD5 不匹配。
	MissingAssetReasonLost    MissingAssetReason = "lost"     // 先前保存的本地对象丢失。
)

// MissingAsset 定义每轮缺件快照，原因使用独立的 MissingAssetReason 常量。
type MissingAsset struct {
	MD5Ext string             `json:"md5ext"` // 上游素材文件名。
	Reason MissingAssetReason `json:"reason"` // 缺失、MD5 不匹配或本地对象丢失。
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
	RequestID        int64        `db:"request_id"`        // 内部请求流水号，主键。
	RunID            uuid.UUID    `db:"run_id"`            // 所属运行。
	ProjectID        int64        `db:"project_id"`        // 目标项目 ID，不要求已在 projects 中存在。
	EndpointKind     EndpointKind `db:"endpoint_kind"`     // 上游接口分类。
	TargetIdentifier string       `db:"target_identifier"` // 脱敏目标，例如 project:1444034134。
	RequestedAt      time.Time    `db:"requested_at"`      // 请求发起时间。
	FirstByteMS      *int64       `db:"first_byte_ms"`     // 首字节耗时（毫秒），未知时为空。
	DurationMS       int64        `db:"duration_ms"`       // 请求总耗时（毫秒）。
	HTTPStatus       *int16       `db:"http_status"`       // HTTP 状态码，网络错误时可为空。
	ResponseBytes    *int64       `db:"response_bytes"`    // 响应字节数，未知时为空。
	RetryNumber      int32        `db:"retry_number"`      // HTTP 重试序号，首次请求为 0。
	ErrorCode        *string      `db:"error_code"`        // 超时、限流等原因码。
	CacheStatus      *string      `db:"cache_status"`      // 可观测到的 CDN 缓存状态。
	Succeeded        bool         `db:"succeeded"`         // 本次请求是否成功。
}
