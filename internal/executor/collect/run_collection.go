package collect

import (
	"encoding/json"
	"time"

	"github.com/google/uuid"
	archiveapi "github.com/goplus/rescratch/api/archive"
	scratch "github.com/goplus/rescratch/internal/executor/upstream/scratch"
)

// CollectionRun 对应 sync.collection_runs，主键为 RunID。
type CollectionRun struct {
	RequestedBy            *string // 提交方身份，旧轮次为空。
	ClientRequestID        *string
	RequestSHA256          *string                        // 任务请求摘要。
	RunID                  uuid.UUID                      // 本轮运行 ID。
	ConfigPath             string                         // 固定样本配置文件路径。
	ConfigSHA256           *string                        // 固定清单的原始字节摘要，无文件来源时为空。
	ConfiguredProjectCount int32                          // 本轮计划处理的项目数。
	Status                 archiveapi.CollectionRunStatus // 当前运行状态。
	StartedAt              time.Time                      // 本轮开始时间。
	FinishedAt             *time.Time                     // 本轮结束时间，未结束时为空。
	RequestedRPS           float64                        // 本轮初始全局请求速率，所有 Worker 共用。
	WorkerCount            int32                          // 本轮 Worker 并发数。
	ThrottleCount          int32                          // 主动降速次数。
	PauseCount             int32                          // 主动暂停次数。
	ControlEvents          []scratch.ControlEvent         // JSONB 控制事件，入库时初始化为空数组。
	Notes                  *string                        // 可选运行备注。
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
