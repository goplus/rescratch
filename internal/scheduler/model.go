// Package scheduler 定义调度核心的领域模型，不依赖站点、数据库或执行器实现。
package scheduler

import (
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

type SchedulingGroup struct {
	ID                      string    // 任务所属组
	Name                    string    // 展示名
	Weight                  int64     // 组间权重
	BillingResource         string    // 首版为 slot_ms
	FairnessWindowMS        *int64    // 为空使用默认窗口
	MaxConcurrency          int32     // 组内在途上限
	QueueCapacity           *int32    // 等待上限，空表示不单独限制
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
	MaxConcurrency  int32                 // 注册并发上限
	Enabled         bool                  // 是否可接单
	SessionID       *string               // 当前进程注册代次
	LastHeartbeatAt *time.Time            // Core 收到心跳的时间
	LatestSnapshot  *api.ExecutorSnapshot // 无心跳时为空
	CreatedAt       time.Time             // 创建时间
	UpdatedAt       time.Time             // 最近变更时间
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
