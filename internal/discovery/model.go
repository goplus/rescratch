package discovery

import "time"

// 时间指针为 nil 表示尚无事实或未安排，不用零时间补齐。
type ScanRange struct {
	ID     RangeID   // 扫描范围编号
	Bounds IDRange   // 该次登记的作品 ID 闭区间
	NextID ProjectID // 尚未分配的最大 ID；Bounds.Low-1 表示耗尽，可为 0。
}

type Target struct {
	ID                 TargetID        // 跟踪目标编号
	ProjectID          ProjectID       // 所属作品 ID
	TaskType           TaskType        // 该目标持续跟踪的任务类型
	ItemKey            ItemKey         // 同一作品和任务类型下的子项标识
	Generation         Generation      // 目标代次，用于识别已被替代的任务
	Status             TargetStatus    // 当前跟踪状态
	Heat               *Heat           // 当前热度等级，未分级时为空
	HeatSource         *HeatSource     // 本次分级依据，未分级时为空
	HeatUpdatedAt      *time.Time      // 最近一次分级时间，未分级时为空
	ObservedRef        *ObservationRef // 最近观察到的结果引用，尚未观察时为空
	AppliedRef         *ObservationRef // 最近成功保存的观察引用，尚未保存时为空
	ObservedModifiedAt *time.Time      // 观察到的作品修改时间，未取得时为空
	AppliedVersionID   *VersionID      // 已保存的归档版本 ID，尚未归档时为空
	Checkpoint         Checkpoint      // nil 表示无该类进度；各任务使用对应的具体类型。
	LastObservedAt     *time.Time      // 最近观察时间，保存失败也可更新
	RetryRound         RetryRound      // 连续补查轮次，正常跟踪时为 0
	RecoveryRef        *RecoveryRef    // 补存可复用的结果引用，无法复用时为空
	LastSuccessAt      *time.Time      // 最近成功时间，失败时保留原值
	NextCheckAt        *time.Time      // 下次允许领取的时间，空表示未排期
}

type HeatSource struct {
	RuleVersion          RuleVersion // 分级规则版本
	ConsecutiveDemotions Count       // 连续满足降级条件的次数
	UnchangedSince       *time.Time  // 连续未变化的起点，尚无依据时为空
	CompleteSamples      Count       // 分级所用的完整样本数
}

// Checkpoint 仅承载业务进度，外部 JSON 不进入领域层。
type Checkpoint interface{ checkpoint() }

type ArchiveCheckpoint struct {
	PendingObservationRef *ObservationRef // 待归档的观察引用，无待办时为空
	PendingObservedAt     *time.Time      // 待归档结果的观察时间，与引用对应
}

func (ArchiveCheckpoint) checkpoint() {}

type CommentStream string

const RootComments CommentStream = "roots"

type CommentsCheckpoint struct {
	Stream          CommentStream // 评论流类型，当前只处理主评论
	NextCursor      *Cursor       // 下一页位置，首页无需提供
	StopAtCommentID *CommentID    // 增量读取的旧边界，首次采集时为空
	Finished        bool          // 本轮是否已到末尾或旧边界
	CoveredAt       *time.Time    // 上次完整覆盖的首页采样时间；首次为空。
	PageNo          Count         // 本轮页码，从 1 开始
	StartedAt       *time.Time    // 本轮首页采样时间，尚未开始时为空
	HeadID          *CommentID    // 首页最新主评论 ID，无评论时为空
	AddedSoFar      Count         // 本轮已累计新增的主评论数
}

func (CommentsCheckpoint) checkpoint() {}

type RepairReason string

const (
	RepairMissing     RepairReason = "missing"
	RepairBadHash     RepairReason = "bad_hash"
	RepairLost        RepairReason = "lost"
	RepairTimeout     RepairReason = "timeout"
	RepairServerError RepairReason = "server_error"
)

func (r RepairReason) Valid() bool {
	switch r {
	case RepairMissing, RepairBadHash, RepairLost, RepairTimeout, RepairServerError:
		return true
	}
	return false
}

type RepairCheckpoint struct {
	FailureReason *RepairReason // 无文件级证据时为空，不能使用整单错误代替。
	RepairRound   RepairRound   // 本次素材修复序号，从 1 开始，与补查轮次分开
	RepairOwnerID *TargetID     // 同一文件的主修复目标 ID，仅跟随其他目标时填写
}

func (RepairCheckpoint) checkpoint() {}

// TargetGeneration 的指针同时表达单项目标及代次，批量单为 nil。
type TargetGeneration struct {
	TargetID   TargetID   // 单项任务关联的跟踪目标
	Generation Generation // 领取时的目标代次，旧代次回执不能推进新进度
}

type Submission struct {
	WorkKey          WorkKey           // 同一工作重发时保持不变的键
	TaskID           *TaskID           // Core 受理后绑定的任务 ID，未确认受理时为空
	RangeID          *RangeID          // 首扫所属范围编号，补查时为空并通过原单追溯
	Target           *TargetGeneration // 领取时的目标和代次，批量任务为空
	Outcome          *Outcome          // 单项目标的处理结果，批量任务为空
	Spec             TaskSpec          // 首次提交的任务参数，重发时原样使用
	Estimate         Estimate          // 首次提交时的估值依据
	ActualUsage      *Usage            // nil 表示未收到；非 nil 仍可按维度缺测。
	ActualDurationMS *Milliseconds     // 最终成功尝试的执行毫秒数，不含排队，缺测时为空
	CreatedAt        time.Time         // 原单落库时间
	AppliedAt        *time.Time        // 结果应用或永久拒绝时间，未处理时为空
	RejectionReason  *RejectionReason  // 永久拒绝原因，其他情况为空
	RetryAt          *time.Time        // 队列满时允许重提的最早时间，发出重试前清空
}

type PendingIDs struct {
	ID                 SetID         // 待处理集合编号
	OriginKey          WorkKey       // 首次产生这些作品 ID 的原单工作键
	Reason             PendingReason // 进入待处理集合的原因
	Members            IDSet         // 同一排期下互不重叠的作品 ID 区间
	InaccessibleSince  *time.Time    // 首次确认不可访问的时间，其他原因为空
	LastInaccessibleAt *time.Time    // 最近确认不可访问的时间，用于计算复扫间隔
	RescanRound        RescanRound   // 已进入的正常复扫轮次，补查不推进
	RetryRound         RetryRound    // 补查轮次，重发原单不递增
	NextCheckAt        *time.Time    // 下次允许领取的时间，空表示停止自动排期
	LastFailureKey     *WorkKey      // 最近失败单的工作键，用于查找恢复凭证
	ClaimedBy          *WorkKey      // 占用集合的工作键，尚未领取时为空
}

type InboxEvent struct {
	Measured        *ItemUsage       // 仅用于估值，成员不参与 Core 结算
	BatchKey        WorkKey          // 仅 Core 批次回执，成员沿用单项应用路径
	CheckDuplicate  bool             // 原单已应用或本页已有同任务回执，需核验是否重复
	MetadataPayload *MetadataPayload // 读取待处理事件时批量关联原单，只用于核验结果范围
	PageIndex       int              // 同一收件时间内按原页顺序处理
	Group           Group            // 读取待处理事件时关联的本地任务组，用于识别跨作品的素材修复
	TargetID        *TargetID        // 读取待处理事件时关联的本地目标，不属于上游事件内容
	ID              EventID          // Core 事件 ID，用于识别重复投递
	TaskID          TaskID           // 关联的 Core 任务 ID，可能早于受理响应到达
	ResultRef       *ResultRef       // 逐项结果引用，成功任务必填
	TaskStatus      TerminalStatus   // Core 报告的任务终态
	Facts           EventFacts       // 终态发生时的用量和业务事实
	ReceivedAt      time.Time        // 发现侧收到事件的时间
	ProcessedAt     *time.Time       // 本地处理完成时间，空表示仍待处理
}

type EventFacts struct {
	Version          FactsVersion   // 事件事实的格式版本
	OccurredAt       time.Time      // Core 记录的终态发生时间，用于划分统计窗口
	ErrorCode        *ErrorCode     // 任务级错误码，无错误时为空
	ActualUsage      *Usage         // 各次执行累计消耗，未上报时为空
	ActualDurationMS *Milliseconds  // 最终成功尝试的执行毫秒数，缺测时为空
	Metadata         *MetadataFacts // 上游提供的元数据汇总，存在时须与逐项结果一致
}

// MetadataFacts 分开记录观察、保存和新增，不把补存当成新的发现。
type MetadataFacts struct {
	Accessible   Count // 确认可访问的作品数，含保存失败项
	Inaccessible Count // 确认不可访问的作品数
	Unknown      Count // 访问结果未知的作品数，不计入命中率分母
	Saved        Count // 成功保存或确认未变化的作品数
	SaveFailed   Count // 已观察但未保存成功的作品数
	IndexedNew   Count // 本次实际新增的索引数
	Comparable   Count // 有前值可比较的作品数
	Changed      Count // 有字段变化的作品数，同一作品只计一次
}

type EventCursor struct {
	Replaying      bool           // 游标失效后，先按页重放，再逐单补查剩余缺口
	RepairRevision *Revision      // 最近一次未补查的订阅缺口，正常翻页不变
	SubscriptionID SubscriptionID // 事件订阅标识，不同订阅独立推进
	NextCursor     *Cursor        // 读取下一页的位置，首次订阅时为空
	Revision       Revision       // 游标版本，写入事件页时校验以防并发覆盖
}
