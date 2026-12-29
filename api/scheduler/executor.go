package schedulerapi

import (
	"encoding/json"
	"time"
)

type Dispatch struct {
	SessionID         string          `json:"session_id,omitempty"`         // 适配器投递时补入原执行器会话
	DispatchID        string          `json:"dispatch_id"`                  // 传输重试沿用，同一任务的新尝试须换号
	AttemptID         string          `json:"attempt_id"`                   // 关联执行尝试
	TaskID            string          `json:"task_id"`                      // 原任务
	TaskType          string          `json:"task_type"`                    // 含版本的操作类型
	Payload           json.RawMessage `json:"payload"`                      // 由执行适配器解释的输入
	Deadline          *time.Time      `json:"deadline,omitempty"`           // 来自任务失效时间
	LeaseID           string          `json:"lease_id"`                     // 本次执行租约
	LeaseExpiresAt    *time.Time      `json:"lease_expires_at,omitempty"`   // 租约到期时间
	Checkpoint        json.RawMessage `json:"checkpoint,omitempty"`         // 可选的恢复引用
	CheckpointVersion int64           `json:"checkpoint_version,omitempty"` // 继续执行时沿用的断点版本
	EffectiveUsage    ResourceVector  `json:"effective_usage"`              // 补齐和校准后的用量
	ReservedUsage     ResourceVector  `json:"reserved_usage"`               // 本次预留的外部累计用量
	ResourcePoolIDs   []string        `json:"resource_pool_ids"`            // 共享限制作用域
}

type ExecutionReport struct {
	DispatchID        string          `json:"dispatch_id"`             // 本次派发
	LeaseID           string          `json:"lease_id"`                // 回报所属租约
	SessionID         string          `json:"session_id"`              // Executor 会话代次
	Sequence          int64           `json:"sequence"`                // 同一派发内递增的回报序号
	State             AttemptStatus   `json:"state"`                   // accepted、running、succeeded、failed、cancelled
	ActualUsage       ResourceVector  `json:"actual_usage"`            // 当前尝试截至本次回报的累计量
	DurationMS        *int64          `json:"duration_ms,omitempty"`   // 本次执行墙钟毫秒，不含本地排队
	Checkpoint        json.RawMessage `json:"checkpoint,omitempty"`    // 不透明恢复引用
	CheckpointVersion int64           `json:"checkpoint_version"`      // 断点版本
	Result            json.RawMessage `json:"result,omitempty"`        // 脱敏的终态摘要
	ResultRef         string          `json:"result_ref,omitempty"`    // 逐项明细的不可变引用
	ErrorCode         string          `json:"error_code,omitempty"`    // 标准错误码
	ErrorMessage      string          `json:"error_message,omitempty"` // 脱敏后的错误
	ScopeID           string          `json:"scope_id,omitempty"`      // 受限流影响的范围
	RetryAt           *time.Time      `json:"retry_at,omitempty"`      // 最早可重试时间
}

// ExecutorResources 仅用于节点快照。nil 表示缺测，使用量为零表示确认无占用。
type ExecutorResources struct {
	CPUMillis     *int64 `json:"cpu_millis,omitempty"`       // 1000 mCPU 为一核
	MemoryBytes   *int64 `json:"memory_bytes,omitempty"`     // 内存字节数
	RxBytesPerSec *int64 `json:"rx_bytes_per_sec,omitempty"` // 入站字节/秒
	TxBytesPerSec *int64 `json:"tx_bytes_per_sec,omitempty"` // 出站字节/秒
	Slots         *int64 `json:"slots,omitempty"`            // 任务执行位数
}

type ExecutorSnapshot struct {
	TempDiskUsedPercent float64           `json:"temp_disk_used_percent,omitempty"` // 临时文件系统使用率
	DatabasePressure    bool              `json:"database_pressure,omitempty"`      // 连接池已满且本窗口新增等待
	ExecutorID          string            `json:"executor_id"`                      // 执行器编号
	SessionID           string            `json:"session_id"`                       // 注册代次
	Sequence            int64             `json:"sequence"`                         // 同一会话内的心跳序号
	State               ExecutorStatus    `json:"state"`                            // ready、busy、draining、unhealthy
	Capacity            ExecutorResources `json:"capacity"`                         // 节点资源上限
	Used                ExecutorResources `json:"used"`                             // 同一窗口的实测值，占位仅用于对账
	Running             int               `json:"running"`                          // 正在执行的任务数
	QueueSize           int               `json:"queue_size"`                       // 本地等待的已受理任务数
	Metrics             json.RawMessage   `json:"metrics,omitempty"`                // 可选的延迟和错误率等
	SampledAt           time.Time         `json:"sampled_at"`                       // 采样结束时间
	SampleWindowMS      int64             `json:"sample_window_ms"`                 // 统计窗口毫秒数
}

// Complete 区分零负载和缺测。缺测快照可留作监控，不能用来调度或校准。
func (r ExecutorResources) Complete() bool {
	return r.CPUMillis != nil && r.MemoryBytes != nil && r.RxBytesPerSec != nil && r.TxBytesPerSec != nil && r.Slots != nil
}

// Valid 检查已知的计量值，容量的物理上限必须为正，执行位允许为零。
func (r ExecutorResources) Valid(capacity bool) bool {
	for _, v := range []*int64{r.CPUMillis, r.MemoryBytes, r.RxBytesPerSec, r.TxBytesPerSec} {
		if v != nil && (*v < 0 || capacity && *v == 0) {
			return false
		}
	}
	return r.Slots == nil || *r.Slots >= 0
}
