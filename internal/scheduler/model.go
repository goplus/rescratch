// Package scheduler 定义调度核心的领域模型，不依赖站点、数据库或执行器实现。
package scheduler

import (
	"encoding/json"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

type Task struct {
	ID          string         // Core 生成的任务 ID
	Spec        api.TaskSpec   // 提交时的不可变输入与初始调度提示
	InputDigest string         // 不含估值和预计用量的输入摘要
	Status      api.TaskStatus // 整张任务的状态
	RetryAt     *time.Time     // 执行失败后独立的退避截止时间
	CreatedAt   time.Time      // 首次登记时间
	UpdatedAt   time.Time      // 最近变更时间
}

type TaskAttempt struct {
	ID                  string             // 尝试 ID
	TaskID              string             // 所属任务
	AttemptNo           int                // 从 1 开始的尝试次数
	ExecutorID          string             // 已预留的节点
	DispatchID          string             // 重发不变的派发 ID
	LeaseID             string             // 本次租约
	LeaseExpiresAt      *time.Time         // 租约到期后须先对账
	Status              string             // unknown 也占用执行位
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

type SchedulingGroup struct {
	ID                      string    // 任务所属组
	Name                    string    // 展示名
	Weight                  int64     // 组间权重
	BillingResource         string    // 首版为 slot_ms
	FairnessWindowMS        *int64    // 为空使用默认窗口
	MaxConcurrency          int       // 组内在途上限
	QueueCapacity           *int      // 等待上限，空表示不单独限制
	AgingAfterMS            int64     // 等待补偿阈值
	FairnessSettledUsage    int64     // 已结算的执行位毫秒
	FairnessReservedUsage   int64     // 未结算的执行位毫秒
	FairnessWindowStartedAt time.Time // 当前公平窗口起点
	Enabled                 bool      // 是否允许派发
	CreatedAt               time.Time // 创建时间
	UpdatedAt               time.Time // 最近变更时间
}

type ResourcePool struct {
	ID              string     // 资源池编号
	Name            string     // 展示名
	Resource        string     // 资源键
	Unit            string     // 计量单位
	Mode            string     // window、rate 或 concurrency
	ScopeID         string     // 共享限制的作用域
	Capacity        int64      // 容量上限
	Reserved        int64      // 已预留的窗口用量或在途数
	Consumed        int64      // 周期内实际消耗
	WindowMS        *int64     // 仅累计池设置周期毫秒数
	WindowStartedAt *time.Time // 当前周期起点
	WindowEndsAt    *time.Time // 当前周期终点
	CooldownUntil   *time.Time // 冷却结束时间
	Enabled         bool       // 是否启用
	UpdatedAt       time.Time  // 最近变更时间
}

type Executor struct {
	ID              string                // 节点稳定 ID
	Name            string                // 展示名
	Endpoint        string                // 适配器地址
	TaskTypes       []string              // 支持的任务版本
	ResourcePoolIDs []string              // 可用的共享池
	MaxConcurrency  int                   // 注册并发上限
	Enabled         bool                  // 是否可接单
	SessionID       *string               // 当前进程注册代次
	LastHeartbeatAt *time.Time            // Core 收到心跳的时间
	LatestSnapshot  *api.ExecutorSnapshot // 无心跳时为空
	CreatedAt       time.Time             // 创建时间
	UpdatedAt       time.Time             // 最近变更时间
}

type Event struct {
	ID          string          // 稳定事件编号
	TaskID      *string         // 可选任务
	AttemptID   *string         // 可选执行尝试
	ExecutorID  *string         // 可选节点
	EventType   string          // 事件种类
	Sequence    int64           // 事件序号
	PublishedAt *time.Time      // 未确认投递时为空
	Payload     json.RawMessage // 事件事实
	CreatedAt   time.Time       // 事件发生时间
}

type SchedulerState struct {
	ScopeID              string    // 共用进度的调度范围
	NormalDispatchCount  int64     // 自上次补充以来的常规派发计数
	EmergencyCredit      int64     // 剩余跨组插队额度
	EmergencyCreditLimit int64     // 最大可积累额度
	EmergencyRatio       float64   // 目标插队比例
	UrgentSlackMS        int64     // 临期线毫秒数
	DispatchDelayGuardMS int64     // 派发预留毫秒数
	EstimatorAlpha       float64   // 任务校准的新样本权重
	RatioMin             float64   // 采样比值下界
	RatioMax             float64   // 采样比值上界
	LeaderEpoch          int64     // 调度主实例代次
	UpdatedAt            time.Time // 最近变更时间
}

type EstimatorState struct {
	ID           string    // 估计器编号
	ScopeType    string    // 任务类型、执行器或资源范围
	ScopeID      string    // 分组标识
	Metric       string    // 校准指标
	Estimate     float64   // 当前估计或修正系数
	Alpha        float64   // 新样本权重
	SampleCount  int64     // 有效样本数
	ModelVersion string    // 校准规则版本
	UpdatedAt    time.Time // 最近变更时间
}
