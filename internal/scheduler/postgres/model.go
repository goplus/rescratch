package postgres

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
)

type TaskAttempt struct {
	ID                  uuid.UUID          // 尝试 ID
	TaskID              uuid.UUID          // 所属任务
	AttemptNo           int32              // 从 1 开始的尝试次数
	ExecutorID          *string            // 领取前为空
	DispatchID          uuid.UUID          // 重发不变的派发 ID
	LeaseID             uuid.UUID          // 本次租约
	LeaseExpiresAt      *time.Time         // 领取时设置的租约截止时间
	Status              api.AttemptStatus  // unknown 也占用执行位
	PushState           *api.PushState     // 首次上报的原始终态
	LastReportSeq       int64              // 已接收的最大回报序号
	Checkpoint          json.RawMessage    // 可选的断点引用
	CheckpointVersion   int64              // 最新断点版本
	EffectiveUsage      api.ResourceVector // 本次采用的累计用量估计
	EffectiveDurationMS int64              // 预计执行毫秒，首版一个执行位对应等量 slot_ms
	ReservedUsage       api.ResourceVector // 已预留的累计预算
	ReservationRefs     json.RawMessage    // 池、窗口和配置版本
	ActualUsage         api.ResourceVector // 本次已确认的累计消耗
	DurationMS          *int64             // 实测执行毫秒，缺测为空
	StartedAt           *time.Time         // 开始执行时间
	FinishedAt          *time.Time         // 执行结束时间
	SettledAt           *time.Time         // 未结算时为空
	ErrorCode           *string            // 可选错误码
	ErrorMessage        *string            // 可选的脱敏说明
	Result              json.RawMessage    // 业务结果引用或摘要
}

type Event struct {
	ID          uuid.UUID       // 稳定事件编号
	TaskID      *uuid.UUID      // 可选任务
	AttemptID   *uuid.UUID      // 可选执行尝试
	ExecutorID  *string         // 可选节点
	EventType   string          // 事件种类
	Sequence    int64           // 事件序号
	PublishedAt *time.Time      // 未确认投递时为空
	Payload     json.RawMessage // 事件事实
	CreatedAt   time.Time       // 事件发生时间
}

type EstimatorState struct {
	ID           uuid.UUID // 估计器编号
	ScopeType    string    // 任务类型、执行器或资源范围
	ScopeID      string    // 分组标识
	Metric       string    // 校准指标
	Estimate     float64   // 当前估计或修正系数
	Alpha        float64   // 新样本权重
	SampleCount  int64     // 有效样本数
	ModelVersion string    // 校准规则版本
	UpdatedAt    time.Time // 最近变更时间
}
