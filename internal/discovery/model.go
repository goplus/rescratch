package discovery

import "time"

// 时间指针为 nil 表示尚无事实或未安排，不用零时间补齐。
type ScanRange struct {
	ID     RangeID
	Bounds IDRange
	NextID ProjectID // 尚未分配的最大 ID；Bounds.Low-1 表示耗尽，可为 0。
}

type Target struct {
	ID                 TargetID
	ProjectID          ProjectID
	TaskType           TaskType
	ItemKey            ItemKey
	Generation         Generation
	Status             TargetStatus
	Heat               *Heat
	HeatSource         *HeatSource
	HeatUpdatedAt      *time.Time
	ObservedRef        *ObservationRef
	AppliedRef         *ObservationRef
	ObservedModifiedAt *time.Time
	AppliedVersionID   *VersionID
	Checkpoint         Checkpoint // nil 表示无该类进度；各任务使用对应的具体类型。
	LastObservedAt     *time.Time
	RetryRound         RetryRound
	RecoveryRef        *RecoveryRef
	LastSuccessAt      *time.Time
	NextCheckAt        *time.Time
}

type HeatSource struct {
	RuleVersion          RuleVersion
	ConsecutiveDemotions Count
	UnchangedSince       *time.Time
	CompleteSamples      Count
}

// Checkpoint 仅承载业务进度，外部 JSON 不进入领域层。
type Checkpoint interface{ checkpoint() }

type ArchiveCheckpoint struct {
	PendingObservationRef *ObservationRef
	PendingObservedAt     *time.Time
}

func (ArchiveCheckpoint) checkpoint() {}

type CommentStream string

const RootComments CommentStream = "roots"

type CommentsCheckpoint struct {
	Stream          CommentStream
	NextCursor      *Cursor
	StopAtCommentID *CommentID
	Finished        bool
	CoveredAt       *time.Time // 上次完整覆盖的首页采样时间；首次为空。
	PageNo          Count
	StartedAt       *time.Time
	HeadID          *CommentID
	AddedSoFar      Count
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
	RepairRound   RepairRound
	RepairOwnerID *TargetID
}

func (RepairCheckpoint) checkpoint() {}

// TargetGeneration 的指针同时表达单项目标及代次，批量单为 nil。
type TargetGeneration struct {
	TargetID   TargetID
	Generation Generation
}

type Submission struct {
	WorkKey          WorkKey
	TaskID           *TaskID
	RangeID          *RangeID
	Target           *TargetGeneration
	Outcome          *Outcome
	Spec             TaskSpec
	Estimate         Estimate
	ActualUsage      *Usage        // nil 表示未收到；非 nil 仍可按维度缺测。
	ActualDurationMS *Milliseconds // 最终成功 Attempt 耗时，不含排队。
	CreatedAt        time.Time
	AppliedAt        *time.Time
	RejectionReason  *RejectionReason
	RetryAt          *time.Time
}

type PendingIDs struct {
	ID                 SetID
	OriginKey          WorkKey
	Reason             PendingReason
	Members            IDSet
	InaccessibleSince  *time.Time
	LastInaccessibleAt *time.Time
	RescanRound        RescanRound
	RetryRound         RetryRound
	NextCheckAt        *time.Time
	LastFailureKey     *WorkKey
	ClaimedBy          *WorkKey
}

type InboxEvent struct {
	ID          EventID
	TaskID      TaskID
	ResultRef   *ResultRef
	TaskStatus  TerminalStatus
	Facts       EventFacts
	ReceivedAt  time.Time
	ProcessedAt *time.Time
}

type EventFacts struct {
	Version          FactsVersion
	OccurredAt       time.Time
	ErrorCode        *ErrorCode
	ActualUsage      *Usage
	ActualDurationMS *Milliseconds
	Metadata         *MetadataFacts
}

// MetadataFacts 分开记录观察、保存和新增，不把补存当成新的发现。
type MetadataFacts struct {
	Accessible   Count
	Inaccessible Count
	Unknown      Count
	Saved        Count
	SaveFailed   Count
	IndexedNew   Count
	Comparable   Count
	Changed      Count
}

type EventCursor struct {
	SubscriptionID SubscriptionID
	NextCursor     *Cursor
	Revision       Revision
}
