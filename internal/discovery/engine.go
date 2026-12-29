package discovery

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"sync"
	"time"
)

var (
	ErrConflict = errors.New("discovery state conflict")
	// ErrInvalidEvent 表示非法事件已跳过，未结算任务由 Reconcile 补收，同页正常事件已持久化。
	ErrInvalidEvent = errors.New("invalid discovery event")
	// ErrEventConflict 表示冲突及同页终态已落库，订阅游标未推进。
	ErrEventConflict  = fmt.Errorf("conflicting duplicate event: %w", ErrConflict)
	ErrStaleCandidate = errors.New("discovery candidate changed")
	ErrCursorExpired  = errors.New("event cursor expired")
)

type Candidate struct {
	Target      *TargetGeneration // 单作品复访的目标和待领取代次
	Previous    *time.Time        // 分档所依据的上次成功或不可访问时间
	Band        int               // 复扫或复访时间档
	Parts       []RescanPart      // 同档复扫合并的原集合，保留各自到期时间
	RangeID     RangeID           // 首扫范围编号，补查时为 0
	Bounds      *IDRange          // 本次待领的首扫闭区间，补查时为空
	SetID       SetID             // 待处理集合编号，首扫时为 0
	IDs         []ProjectID       // 从待处理集合中选出的作品 ID
	OriginKey   WorkKey           // 补查所属的原始批次工作键
	FailureKey  WorkKey           // 最近失败单的工作键，用于核对恢复依据
	Reason      PendingReason     // 产生待处理集合的原因，首扫时为空
	RetryRound  RetryRound        // 待领取的补查轮次，首扫时为 0
	EligibleAt  time.Time         // 本单允许执行的最早时间
	RecoveryRef *RecoveryRef      // 有可复用结果时只补存，否则重新获取
}

func (c Candidate) Objects() Count {
	if c.Bounds != nil {
		return Count(c.Bounds.High - c.Bounds.Low + 1)
	}
	return Count(len(c.IDs))
}
func (c Candidate) Mode() ExecutionMode {
	if c.RecoveryRef != nil {
		return ExecutionSave
	}
	return ExecutionFetch
}

type RescanPart struct {
	SetID SetID       // 原待办集合
	IDs   []ProjectID // 本次选中的成员
	Due   time.Time   // 该集合原定复扫时间
}

func (c Candidate) Group() Group {
	if c.Target != nil {
		return GroupRefresh
	}
	if c.Reason == PendingInaccessible || c.Band > 0 {
		return GroupRescan
	}
	return GroupDiscovery
}
func (c Candidate) Key() WorkKey {
	if c.Target != nil {
		return WorkKey(fmt.Sprintf("refresh:v1:%d:%d", c.Target.TargetID, c.Target.Generation))
	}
	if c.Bounds != nil {
		return WorkKey(fmt.Sprintf("index:v1:%d-%d:1", c.Bounds.Low, c.Bounds.High))
	}
	keys := sha256.New()
	for _, id := range c.IDs {
		fmt.Fprintf(keys, "%d,", id)
	}
	return WorkKey(fmt.Sprintf("index:v1:pending-%d:%x:%d", c.SetID, keys.Sum(nil), c.RetryRound))
}

type FeedbackKind string

const (
	Accepted  FeedbackKind = "accepted"
	QueueFull FeedbackKind = "queue_full"
	Rejected  FeedbackKind = "rejected"
)

type Feedback struct {
	Kind    FeedbackKind    // 受理、队列满或永久拒绝
	WorkKey WorkKey         // 须与原单一致的工作键
	Group   Group           // 须与原单一致的调度组
	TaskID  TaskID          // 受理后返回的 Core 任务 ID
	RetryAt *time.Time      // 队列满时允许重提的最早 UTC 时间，其他情况为空
	Reason  RejectionReason // 永久拒绝的原因，其他情况为空
}

func (f Feedback) Validate(s TaskSpec) error {
	if f.WorkKey != s.WorkKey || f.Group != s.Group {
		return fmt.Errorf("feedback identity mismatch")
	}
	switch f.Kind {
	case Accepted:
		if f.TaskID != "" && f.RetryAt == nil && f.Reason == "" {
			return nil
		}
	case QueueFull:
		if f.TaskID == "" && f.RetryAt != nil && !f.RetryAt.IsZero() && f.Reason == "" {
			_, offset := f.RetryAt.Zone()
			if offset != 0 {
				return fmt.Errorf("retry time must use UTC")
			}
			return nil
		}
	case Rejected:
		if f.TaskID == "" && f.Reason != "" && f.RetryAt == nil {
			return nil
		}
	}
	return fmt.Errorf("invalid submission feedback")
}

type AvatarPayload struct {
	ProjectID ProjectID
	UserID    int64
	Username  string
}

type ItemUsage struct {
	Usage    Usage
	Duration Milliseconds
}
type MetadataResult struct {
	Measured       *ItemUsage      `json:",omitempty"`
	Avatar         *AvatarPayload  `json:",omitempty"`
	ModifiedAt     *time.Time      // 本次元数据的上游修改时间，未取得时为空
	Snapshot       *Observation    // 已保存的指标快照，仅保存索引时为空
	SharedAt       *time.Time      // 作品公开时间，缺测时为空
	ProjectID      ProjectID       // 本条结果对应的作品 ID
	ObservedAt     *time.Time      // 实际观察时间，未取得观察结果时可为空
	Outcome        Outcome         // 作品的访问和保存结果
	ObservationRef *ObservationRef // 本次观察的凭证，保存失败时也须保留
	ReceiptRef     *ReceiptRef     // 保存回执引用，保存成功时必填
	RecoveryRef    *RecoveryRef    // 可用于补存的结果引用，缺失时须重新获取
	ErrorCode      *ErrorCode      // 单个作品的失败原因，保存失败时必填
	IndexedNew     *bool           // 是否新增索引，未确认保存时为空
	Changed        *bool           // 与前值相比是否变化，无法比较时为空
	RetryAt        *time.Time      // 该作品允许重试的最早时间，空表示无额外冷却
}

type ItemResult struct {
	Measured  *ItemUsage
	Key       WorkKey
	ProjectID ProjectID
	Result    *CollectionResult
	ErrorCode ErrorCode
}
type ResultPage struct {
	Results    []ItemResult
	Collection *CollectionResult // 归档、主评论或文件修复的单目标结果
	Version    FactsVersion      // 逐项结果格式版本
	TaskID     TaskID            // 整页结果所属的 Core 任务 ID
	Items      []MetadataResult  // 本页的逐项元数据结果
	NextCursor *Cursor           // 下一页读取位置，末页为空
}

type EventPage struct {
	Active      []TaskID     // 重放时可由非终态事件证明该任务仍在事件流中
	Full        bool         // 原始页已满，可能还有后续事件
	CursorReset bool         // 本页从失效游标重新开始，须与新位置一起记录补查请求
	Events      []InboxEvent // 按订阅顺序返回的事件
	NextCursor  *Cursor      // 整页入库后保存的续读位置
}

type TaskSnapshot struct {
	TaskID   TaskID      // 被查询的 Core 任务 ID
	Terminal *InboxEvent // 任务终态对应的事件，尚未结束时为空
}

type SchedulerClient interface {
	SubmitTask(context.Context, TaskSpec) (Feedback, error)
	GetTask(context.Context, TaskID) (TaskSnapshot, error)
	WatchEvents(context.Context, EventCursor) (EventPage, error)
}

type ResultReader interface {
	ReadResult(context.Context, ResultRef, *Cursor, int) (ResultPage, error)
}

type UsageDefaults interface {
	Defaults(context.Context, TaskType, ExecutionMode) (UsageDefault, error)
}

type Repository interface {
	ClaimCollection(context.Context, Group, time.Time, CollectionDefaults, UsageDefaults) (*Submission, bool, error)
	ApplyCollection(context.Context, InboxEvent, *CollectionResult, time.Time) error
	RegisterRange(context.Context, IDRange) error
	SelectCandidate(context.Context, int, time.Time) (*Candidate, error)
	EstimateInput(context.Context, Candidate, time.Time) (ScanInput, error)
	Claim(context.Context, Candidate, TaskSpec, Estimate) (Submission, error)
	WaitingGroup(context.Context, Group) (*Submission, error)
	FollowCandidate(context.Context, Group, int, time.Time, bool) (*Candidate, error)
	PrepareSend(context.Context, WorkKey, time.Time, bool) (bool, error)
	RecordFeedback(context.Context, WorkKey, Feedback, time.Time) error
	Cursor(context.Context, SubscriptionID) (EventCursor, error)
	FinishRepair(context.Context, EventCursor) error
	RepairTasks(context.Context, time.Time, int) ([]TaskID, error)
	RecordRepairs(context.Context, EventCursor, []TaskID, []TaskID, time.Time) error
	Receive(context.Context, EventCursor, EventPage, time.Time) error
	ReadyEvents(context.Context, int, *InboxEvent, time.Time) ([]InboxEvent, error)
	ReuseReceipt(context.Context, EventID, time.Time) (bool, error)
	MarkApplyFailure(context.Context, EventID, error, time.Time) error
	SubmissionForTask(context.Context, TaskID) (*Submission, error)
	MissingReceipts(context.Context, time.Time, *ReceiptKey, int) ([]ReceiptKey, error)
	Recover(context.Context, InboxEvent, time.Time) error
	Apply(context.Context, InboxEvent, []MetadataResult, []TaskType, time.Time) error
}

type Settings struct {
	BatchLimits map[Group]int      // 按组覆盖；首扫和未指定的复扫使用 BatchSize
	Collection  CollectionDefaults // 归档、评论和修复冷启动参数
	Refresh     Probability        // 无可比记录时的元数据变化率
	Rescan      Probability        // 无确认记录时的恢复公开率
	Enabled     bool               // 是否允许新领取和重提已确认未受理的原单
	Bounds      IDRange            // 配置的作品 ID 闭区间
	BatchSize   int                // 每批最多领取的作品数
	ColdStart   Probability        // 无确认样本时采用的首扫命中率
	Track       []TaskType         // 成功采集后登记的跟踪类型
	Concurrency Count              // 预计执行并发数，未知时为 0，不估算耗时
}

type Engine struct {
	Store        Repository      // 发现侧的任务、进度及回执存储
	Core         SchedulerClient // 负责提交任务、查询状态和订阅事件的调度客户端
	Results      ResultReader    // 凭结果引用分页读取逐项明细
	Defaults     UsageDefaults   // 历史样本不足时提供基准用量
	Settings     Settings        // 当前生效的扫描与跟踪配置
	Subscription SubscriptionID  // 读取和推进事件游标所用的订阅标识
	Timing       TimingRecorder  // 可选的阶段耗时记录器
}

// Stage 是 Discovery 主循环中的可观测阶段。
type Stage string

const (
	StageReceive      Stage = "receive"
	StageApply        Stage = "apply"
	StageReadResult   Stage = "read_result"
	StageWriteResult  Stage = "write_result"
	StageReconcile    Stage = "reconcile"
	StageCandidate    Stage = "candidate"
	StageEstimate     Stage = "estimate"
	StageClaim        Stage = "claim"
	StageSubmit       Stage = "submit"
	StageFirstReceipt Stage = "first_receipt"
)

// StageTiming 记录一次阶段执行。错误阶段也会记录，便于区分慢查和失败。
type StageTiming struct {
	Stage    Stage
	Group    Group
	Started  time.Time
	Duration time.Duration
	Err      error
}

type TimingRecorder interface {
	RecordStage(StageTiming)
}

func (e Engine) recordStage(stage Stage, group Group, started time.Time, err error) {
	if e.Timing != nil {
		e.Timing.RecordStage(StageTiming{Stage: stage, Group: group, Started: started, Duration: time.Since(started), Err: err})
	}
}

func (e Engine) Start(ctx context.Context) error {
	return e.Store.RegisterRange(ctx, e.Settings.Bounds)
}

// Step 执行一次完整迭代，等待本轮各组提交完成后再返回。
func (e Engine) Step(ctx context.Context, now time.Time) (bool, error) {
	return e.step(ctx, now, true)
}

// ReceiveAndApply 单轮收件并应用，不提交新任务。
func (e Engine) ReceiveAndApply(ctx context.Context, now time.Time) (bool, error) {
	return e.step(ctx, now, false)
}

func (e Engine) step(ctx context.Context, now time.Time, submit bool) (bool, error) {
	now = now.UTC().Truncate(time.Microsecond)
	_, fatal, watchErr := e.receive(ctx, now, true)
	if fatal {
		return false, watchErr
	}
	started := time.Now().UTC()
	progress, applyErr := e.applyPending(ctx, now)
	e.recordStage(StageApply, "", started, applyErr)
	if !submit {
		return progress, errors.Join(watchErr, applyErr)
	}
	var submitted bool
	var submitErr error
	type result struct {
		progress bool
		err      error
	}
	var results [len(submissionGroups)]result
	var wg sync.WaitGroup
	for i, group := range submissionGroups {
		wg.Go(func() { results[i].progress, results[i].err = e.submitGroup(ctx, now, group) })
	}
	wg.Wait()
	for i, r := range results {
		submitted = submitted || r.progress
		if r.err != nil {
			submitErr = errors.Join(submitErr, fmt.Errorf("%s: %w", submissionGroups[i], r.err))
		}
	}
	return progress || submitted, errors.Join(watchErr, applyErr, submitErr)
}

// 订阅暂时不可用时，单次运行仍可处理已收件的结果并提交其他组。
func (e Engine) receive(ctx context.Context, now time.Time, inlineRepair bool) (progress, fatal bool, err error) {
	cursor, err := e.Store.Cursor(ctx, e.Subscription)
	if err != nil {
		return false, true, err
	}
	started := time.Now().UTC()
	page, err := e.Core.WatchEvents(ctx, cursor)
	e.recordStage(StageReceive, "", started, err)
	if errors.Is(err, ErrCursorExpired) {
		page, err = e.Core.WatchEvents(ctx, EventCursor{SubscriptionID: e.Subscription})
		if err != nil {
			return false, true, err
		}
		page.CursorReset = true
	} else if err != nil {
		return false, false, err
	}
	started = time.Now().UTC()
	err = e.Store.Receive(ctx, cursor, page, now)
	e.recordStage(StageFirstReceipt, "", started, err)
	if err != nil && !errors.Is(err, ErrEventConflict) && !errors.Is(err, ErrInvalidEvent) {
		return false, true, err
	}
	if inlineRepair && (page.CursorReset || cursor.RepairRevision != nil || errors.Is(err, ErrInvalidEvent)) {
		_, repairErr := e.repairGap(ctx, now)
		err = errors.Join(err, repairErr)
	}
	// 非终态事件在客户端被过滤，仍应连续读取后续页。
	advanced := page.NextCursor != nil && (cursor.NextCursor == nil || *page.NextCursor != *cursor.NextCursor)
	return advanced && err == nil, false, err
}

// 整页保存核对进度。中断最多重做当前页，其他任务失败不会重扫成功页。
func (e Engine) repairGap(ctx context.Context, now time.Time) (bool, error) {
	cursor, err := e.Store.Cursor(ctx, e.Subscription)
	if err != nil || cursor.RepairRevision == nil || cursor.Replaying {
		return false, err
	}
	const limit = 100
	ids, err := e.Store.RepairTasks(ctx, now, limit)
	if err != nil {
		return false, err
	}
	if len(ids) == 0 {
		return false, e.Store.FinishRepair(ctx, cursor)
	}
	started := time.Now()
	var done, retry []TaskID
	var failures error
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		if err := e.reconcileTask(ctx, id, now); err != nil {
			retry = append(retry, id)
			failures = errors.Join(failures, fmt.Errorf("task %s: %w", id, err))
		} else {
			done = append(done, id)
		}
	}
	err = e.Store.RecordRepairs(ctx, cursor, done, retry, now)
	if err == nil && len(ids) < limit && len(retry) == 0 {
		err = e.Store.FinishRepair(ctx, cursor)
	}
	failures = errors.Join(failures, err)
	e.recordStage(StageReconcile, "", started, failures)
	return len(ids) == limit, failures
}

// RunReceipts 让订阅、应用和异常补查独立退避。重启后继续处理未完成的缺口。
func (e Engine) RunReceipts(ctx context.Context) {
	var wg sync.WaitGroup
	wg.Go(func() {
		runLoop(ctx, "订阅收件失败", func(ctx context.Context, now time.Time) (bool, error) {
			progress, _, err := e.receive(ctx, now, false)
			return progress, err
		})
	})
	wg.Go(func() {
		runLoop(ctx, "应用回执失败", func(ctx context.Context, now time.Time) (bool, error) {
			started := time.Now()
			progress, err := e.applyPending(ctx, now)
			e.recordStage(StageApply, "", started, err)
			// 单条失败已持久化重试时间，不应让正常页跟着退避。
			if err != nil && errors.Is(err, errDeferred) && ctx.Err() == nil {
				slog.Warn("回执已延后重试", "error", err)
				return progress, nil
			}
			return progress, err
		})
	})
	wg.Go(func() {
		runLoop(ctx, "补查终态失败", func(ctx context.Context, now time.Time) (bool, error) {
			return e.repairGap(ctx, now)
		})
	})
	wg.Wait()
}

var errDeferred = errors.New("receipt retry scheduled")

func (e Engine) applyPending(ctx context.Context, now time.Time) (bool, error) {
	const pageSize = 100
	const maxPagesPerStep = 10
	var after *InboxEvent
	var applyErr error
	progress := false
	failed := make(map[receiptGroup]bool)
	for page := 0; page < maxPagesPerStep; page++ {
		events, err := e.Store.ReadyEvents(ctx, pageSize, after, now)
		if err != nil {
			return progress, errors.Join(applyErr, err)
		}
		done, pageErr := e.applyPage(ctx, events, now, failed)
		progress = progress || done
		applyErr = errors.Join(applyErr, pageErr)
		if len(events) < pageSize || progress {
			return progress, applyErr
		}
		after = &events[len(events)-1]
	}
	return progress, applyErr
}

// 单目标跨代次保序，批量任务按任务 ID 保序。各页之间有完成屏障。
type receiptGroup struct {
	target TargetID
	task   TaskID
}

func (e Engine) applyPage(ctx context.Context, events []InboxEvent, now time.Time, failed map[receiptGroup]bool) (bool, error) {
	// 修复回执会核验同一素材的所有作品引用，不能越过创建这些引用的归档回执。
	// 按收件顺序分段，修复前后的普通回执仍按目标并行。
	var progress bool
	var failures error
	apply := func(part []InboxEvent) {
		if len(part) == 0 {
			return
		}
		done, err := e.applyBatch(ctx, part, now, failed)
		progress = progress || done
		failures = errors.Join(failures, err)
	}
	// 一个任务的两份回执也可能被素材修复屏障隔开。
	seen := make(map[TaskID]bool, len(events))
	for i, event := range events {
		if seen[event.TaskID] {
			events[i].CheckDuplicate = true
		}
		seen[event.TaskID] = true
	}
	start := 0
	for i, event := range events {
		if event.Group == GroupRepair {
			apply(events[start:i])
			apply(events[i : i+1])
			start = i + 1
		}
	}
	apply(events[start:])
	return progress, failures
}

type collectionWriter interface {
	ApplyCollections(context.Context, []InboxEvent, []*CollectionResult, time.Time) error
}

func (e Engine) readCollection(ctx context.Context, event InboxEvent) (*CollectionResult, error) {
	if event.ResultRef == nil {
		return nil, nil
	}
	started := time.Now()
	page, err := e.Results.ReadResult(ctx, *event.ResultRef, nil, 1)
	e.recordStage(StageReadResult, event.Group, started, err)
	if err != nil {
		return nil, err
	}
	if page.TaskID != event.TaskID || page.Version != 1 || page.Collection == nil || len(page.Items) > 0 || page.NextCursor != nil {
		return nil, ErrConflict
	}
	return page.Collection, nil
}

func (e Engine) applyBatch(ctx context.Context, events []InboxEvent, now time.Time, failed map[receiptGroup]bool) (bool, error) {
	writer, _ := e.Store.(collectionWriter)
	type batch struct {
		result   *CollectionResult
		key      receiptGroup
		events   []InboxEvent
		progress bool
		err      error
	}
	groups := make(map[receiptGroup]*batch)
	var ordered []*batch
	for _, event := range events {
		key := receiptGroup{task: event.TaskID}
		if event.TargetID != nil {
			key = receiptGroup{target: *event.TargetID}
		}
		if failed[key] {
			continue
		}
		if groups[key] == nil {
			groups[key] = &batch{key: key}
			ordered = append(ordered, groups[key])
		}
		groups[key].events = append(groups[key].events, event)
	}
	jobs := make(chan *batch, len(ordered))
	// 一页中的大批次可能来自同一组。按组轮流进入原有的四个应用位，
	// 避免排在页尾的复访等待整页归档。目标内部顺序和修复屏障保持不变。
	lanes := make(map[Group][]*batch)
	var order []Group
	for _, b := range ordered {
		g := b.events[0].Group
		if len(lanes[g]) == 0 {
			order = append(order, g)
		}
		lanes[g] = append(lanes[g], b)
	}
	for len(order) > 0 {
		next := order[:0]
		for _, g := range order {
			jobs <- lanes[g][0]
			lanes[g] = lanes[g][1:]
			if len(lanes[g]) > 0 {
				next = append(next, g)
			}
		}
		order = next
	}
	close(jobs)
	var wg sync.WaitGroup
	for range min(4, len(ordered)) {
		wg.Go(func() {
			for b := range jobs {
				for _, event := range b.events {
					if ctx.Err() != nil {
						return
					}
					started := time.Now()
					var done bool
					var err error
					if writer != nil && len(b.events) == 1 && event.TargetID != nil && !event.CheckDuplicate && event.BatchKey == "" && event.MetadataPayload == nil && event.ResultRef != nil && event.TaskStatus == TaskSucceeded && (event.Group == GroupArchive || event.Group == GroupComments) {
						b.result, err = e.readCollection(ctx, event)
					} else {
						done, err = e.apply(ctx, event, now)
					}
					if err != nil {
						if ctx.Err() == nil {
							if saveErr := e.Store.MarkApplyFailure(ctx, event.ID, err, now.Add(time.Since(started).Truncate(time.Second))); saveErr != nil {
								err = errors.Join(err, saveErr)
							} else {
								err = errors.Join(err, errDeferred)
							}
						}
						b.err = fmt.Errorf("event %s: %w", event.ID, err)
						break
					}
					b.progress = b.progress || done
				}
			}
		})
	}
	wg.Wait()
	// 旧单沿用四个读取位。同一目标有多张回执时仍逐条处理。
	for _, g := range []Group{GroupArchive, GroupComments} {
		var ready []*batch
		var pending []InboxEvent
		var results []*CollectionResult
		for _, b := range ordered {
			if b.result != nil && b.events[0].Group == g {
				ready = append(ready, b)
				pending = append(pending, b.events[0])
				results = append(results, b.result)
			}
		}
		if len(ready) == 0 {
			continue
		}
		started := time.Now()
		var batchErr error
		if len(ready) > 1 {
			batchErr = writer.ApplyCollections(ctx, pending, results, now)
		}
		var writeErr error
		for _, b := range ready {
			if len(ready) > 1 && batchErr == nil {
				b.progress = true
				continue
			}
			event := b.events[0]
			if cause := e.Store.ApplyCollection(ctx, event, b.result, now); cause != nil {
				writeErr = errors.Join(writeErr, cause)
				b.err = cause
				if ctx.Err() == nil {
					saved := e.Store.MarkApplyFailure(ctx, event.ID, cause, now.Add(time.Since(started).Truncate(time.Second)))
					if saved == nil {
						saved = errDeferred
					}
					b.err = errors.Join(cause, saved)
				}
			} else {
				b.progress = true
			}
		}
		e.recordStage(StageWriteResult, g, started, writeErr)
	}
	var progress bool
	var failures error
	for _, b := range ordered {
		progress = progress || b.progress
		if b.err != nil {
			failed[b.key] = true
			failures = errors.Join(failures, b.err)
		}
	}
	return progress, errors.Join(failures, ctx.Err())
}

var submissionGroups = [...]Group{GroupDiscovery, GroupRefresh, GroupRescan, GroupArchive, GroupComments, GroupRepair}

// RunSubmissions 为每组保留一个提交循环。单组退避不影响收件或其他组。
func (e Engine) RunSubmissions(ctx context.Context) {
	var wg sync.WaitGroup
	for _, group := range submissionGroups {
		wg.Go(func() {
			runLoop(ctx, "任务提交失败", func(ctx context.Context, now time.Time) (bool, error) {
				progress, err := e.submitGroup(ctx, now, group)
				return progress && err == nil, err
			}, "group", group)
		})
	}
	wg.Wait()
}

// 各循环独立退避。仅整轮成功且有进展时立即取下一页。
func runLoop(ctx context.Context, name string, step func(context.Context, time.Time) (bool, error), attrs ...any) {
	delay := time.Second
	for ctx.Err() == nil {
		progress, err := step(ctx, time.Now().UTC().Truncate(time.Microsecond))
		if ctx.Err() != nil {
			return
		}
		if err != nil {
			slog.Warn(name, append(attrs, "error", err)...)
		}
		if progress && err == nil {
			delay = time.Second
			continue
		}
		if err != nil {
			delay = min(delay*2, 30*time.Second)
		} else {
			delay = time.Second
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(delay):
		}
	}
}

func (e Engine) submitGroup(ctx context.Context, now time.Time, group Group) (bool, error) {
	started := time.Now().UTC()
	done, err := e.submitGroupMeasured(ctx, now, group)
	if done || err != nil {
		e.recordStage(StageSubmit, group, started, err)
	}
	return done, err
}

func (e Engine) submitGroupMeasured(ctx context.Context, now time.Time, group Group) (bool, error) {
	if store, ok := e.Store.(BatchStore); ok && group != GroupDiscovery && group != GroupRescan {
		if handled, progress, err := e.submitBatch(ctx, store, group, now); handled || err != nil {
			return progress, err
		}
	}
	return e.submitOne(ctx, now, group)
}
func (e Engine) submitOne(ctx context.Context, now time.Time, group Group) (bool, error) {
	waiting, err := e.Store.WaitingGroup(ctx, group)
	if err != nil {
		return false, err
	}
	if waiting != nil {
		if waiting.RetryAt != nil && (!e.Settings.Enabled || now.Before(*waiting.RetryAt)) {
			return false, nil
		}
		ready, err := e.Store.PrepareSend(ctx, waiting.WorkKey, now, e.Settings.Enabled)
		if err != nil || !ready {
			return false, err
		}
		f, err := e.Core.SubmitTask(ctx, waiting.Spec)
		if err != nil {
			return false, err
		}
		if err = f.Validate(waiting.Spec); err != nil {
			return false, err
		}
		return true, e.Store.RecordFeedback(ctx, waiting.WorkKey, f, now)
	}
	if !e.Settings.Enabled {
		return false, nil
	}
	// 开启组批时这里只处理升级前尚未提交的单项，避免并发到期的目标绕过组批。
	if _, ok := e.Store.(BatchStore); ok && group != GroupDiscovery && group != GroupRescan && e.Settings.BatchLimits[group] > 1 && (group != GroupRefresh || slices.Contains(e.Settings.Track, TaskMetadata)) {
		return false, nil
	}
	task, _ := group.TaskType()
	if task != TaskMetadata {
		track := task
		if task == TaskRepair {
			track = TaskArchive
		}
		if !slices.Contains(e.Settings.Track, track) {
			return false, nil
		}
		sub, local, err := e.Store.ClaimCollection(ctx, group, now, e.Settings.Collection, e.Defaults)
		if err != nil || sub == nil {
			return local, err
		}
		return e.send(ctx, *sub, now)
	}
	var candidate *Candidate
	if group == GroupDiscovery {
		started := time.Now().UTC()
		candidate, err = e.Store.SelectCandidate(ctx, e.Settings.BatchSize, now)
		e.recordStage(StageCandidate, group, started, err)
	} else {
		started := time.Now().UTC()
		limit := e.Settings.BatchSize
		if group == GroupRescan && e.Settings.BatchLimits[group] > 0 {
			limit = e.Settings.BatchLimits[group]
		}
		candidate, err = e.Store.FollowCandidate(ctx, group, limit, now, slices.Contains(e.Settings.Track, TaskMetadata))
		e.recordStage(StageCandidate, group, started, err)
	}
	if err != nil || candidate == nil {
		return false, err
	}
	started := time.Now().UTC()
	input, err := e.Store.EstimateInput(ctx, *candidate, now)
	e.recordStage(StageEstimate, group, started, err)
	if err != nil {
		return false, err
	}
	spec, snapshot, err := e.scanSpec(ctx, group, candidate, input)
	if err != nil {
		return false, err
	}
	started = time.Now().UTC()
	sub, err := e.Store.Claim(ctx, *candidate, spec, snapshot)
	e.recordStage(StageClaim, group, started, err)
	if errors.Is(err, ErrStaleCandidate) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return e.send(ctx, sub, now)
}
func (e Engine) send(ctx context.Context, sub Submission, now time.Time) (bool, error) {
	f, err := e.Core.SubmitTask(ctx, sub.Spec)
	if err != nil {
		return true, err
	}
	if err = f.Validate(sub.Spec); err != nil {
		return true, err
	}
	return true, e.Store.RecordFeedback(ctx, sub.WorkKey, f, now)
}

type ReceiptKey struct {
	CreatedAt time.Time
	WorkKey   WorkKey
	TaskID    TaskID
}

// Reconcile 补收未结算任务的终态。供显式对账和订阅缺口恢复使用。
func (e Engine) Reconcile(ctx context.Context, now time.Time) (failures error) {
	const pageSize = 100
	started := time.Now().UTC()
	defer func() { e.recordStage(StageReconcile, "", started, failures) }()
	var after *ReceiptKey
	for {
		pending, err := e.Store.MissingReceipts(ctx, now, after, pageSize)
		if err != nil {
			return errors.Join(failures, err)
		}
		for _, k := range pending {
			if err := ctx.Err(); err != nil {
				return errors.Join(failures, err)
			}
			if err := e.reconcileTask(ctx, k.TaskID, now); err != nil {
				failures = errors.Join(failures, fmt.Errorf("task %s: %w", k.TaskID, err))
			}
		}
		if len(pending) < pageSize {
			return failures
		}
		after = &pending[len(pending)-1]
	}
}

func (e Engine) reconcileTask(ctx context.Context, id TaskID, now time.Time) error {
	snapshot, err := e.Core.GetTask(ctx, id)
	if err != nil {
		return err
	}
	if snapshot.TaskID != id {
		return ErrConflict
	}
	if snapshot.Terminal == nil {
		return nil
	}
	event := *snapshot.Terminal
	if event.TaskID != id {
		return ErrConflict
	}
	return e.Store.Recover(ctx, event, now)
}

func (e Engine) apply(ctx context.Context, event InboxEvent, now time.Time) (bool, error) {
	if event.CheckDuplicate {
		if reused, err := e.Store.ReuseReceipt(ctx, event.ID, now); err != nil || reused {
			return reused, err
		}
	}
	if event.BatchKey != "" {
		return e.applyDispatch(ctx, event, now)
	}
	payload := event.MetadataPayload
	if payload == nil {
		result, err := e.readCollection(ctx, event)
		if err != nil {
			return false, err
		}
		started := time.Now()
		err = e.Store.ApplyCollection(ctx, event, result, now)
		e.recordStage(StageWriteResult, event.Group, started, err)
		return err == nil, err
	}
	ids := payload.ProjectIDs
	if payload.Range != nil {
		if payload.Range.High-payload.Range.Low >= MaxBatchSize {
			return false, fmt.Errorf("result range exceeds batch limit")
		}
		ids = make([]ProjectID, 0, payload.Range.High-payload.Range.Low+1)
		for id := payload.Range.Low; id <= payload.Range.High; id++ {
			ids = append(ids, id)
		}
	}
	var items []MetadataResult
	if event.ResultRef == nil {
		for _, id := range ids {
			items = append(items, MetadataResult{
				ProjectID: id,
				Outcome:   OutcomeUnknown,
				ErrorCode: event.Facts.ErrorCode,
			})
		}
	} else {
		var cursor *Cursor
		visited := map[Cursor]bool{}
		for {
			started := time.Now()
			p, err := e.Results.ReadResult(ctx, *event.ResultRef, cursor, 1000)
			e.recordStage(StageReadResult, event.Group, started, err)
			if err != nil {
				return false, err
			}
			if p.Version != 1 || p.TaskID != event.TaskID || len(p.Items) > 1000 {
				return false, ErrConflict
			}
			items = append(items, p.Items...)
			if len(items) > len(ids) {
				return false, ErrConflict
			}
			if p.NextCursor == nil {
				break
			}
			if *p.NextCursor == "" || visited[*p.NextCursor] {
				return false, ErrConflict
			}
			visited[*p.NextCursor] = true
			cursor = p.NextCursor
		}
	}
	if event.Group == GroupRefresh {
		for _, item := range items {
			if (item.Outcome == OutcomeSaved || item.Outcome == OutcomeUnchanged) && item.Snapshot == nil {
				return false, fmt.Errorf("refresh result lacks saved snapshot")
			}
		}
	}
	if err := ValidateResults(ids, items); err != nil {
		return false, err
	}
	started := time.Now()
	err := e.Store.Apply(ctx, event, items, e.Settings.Track, now)
	e.recordStage(StageWriteResult, event.Group, started, err)
	return err == nil, err
}

func ValidateResults(ids []ProjectID, items []MetadataResult) error {
	if len(ids) != len(items) {
		return fmt.Errorf("incomplete result items")
	}
	wanted := make(map[ProjectID]bool, len(ids))
	for _, id := range ids {
		wanted[id] = true
	}
	for _, item := range items {
		if !wanted[item.ProjectID] {
			return fmt.Errorf("duplicate or out-of-range result")
		}
		delete(wanted, item.ProjectID)
		if a := item.Avatar; a != nil && (!a.Valid() || a.ProjectID != item.ProjectID || (item.Outcome != OutcomeSaved && item.Outcome != OutcomeUnchanged)) {
			return fmt.Errorf("invalid avatar observation")
		}
		switch item.Outcome {
		case OutcomeSaved, OutcomeUnchanged:
			if item.ObservedAt == nil || item.ObservedAt.IsZero() || item.ObservationRef == nil || *item.ObservationRef == "" || item.ReceiptRef == nil || *item.ReceiptRef == "" || (item.IndexedNew == nil && item.Snapshot == nil) {
				return fmt.Errorf("saved result lacks observation or receipt")
			}
		case OutcomeSaveFailed:
			if item.ObservedAt == nil || item.ObservedAt.IsZero() || item.ObservationRef == nil || *item.ObservationRef == "" || item.ErrorCode == nil || *item.ErrorCode == "" {
				return fmt.Errorf("save failure lacks observation evidence")
			}
		case OutcomeInaccessible:
			if item.ObservedAt == nil || item.ObservedAt.IsZero() {
				return fmt.Errorf("inaccessible result lacks observation time")
			}
		case OutcomeUnknown:
		default:
			return fmt.Errorf("invalid metadata result outcome")
		}
		if item.Snapshot != nil {
			if item.ObservedAt == nil || !item.Snapshot.ObservedAt.Equal(*item.ObservedAt) || item.Snapshot.ObservationID <= 0 {
				return ErrConflict
			}
			for _, v := range item.Snapshot.Values() {
				if v != nil && *v < 0 {
					return ErrConflict
				}
			}
		}
		if item.RecoveryRef != nil && *item.RecoveryRef == "" {
			return fmt.Errorf("empty recovery reference")
		}
	}
	return nil
}

func (e Engine) scanSpec(ctx context.Context, group Group, candidate *Candidate, input ScanInput) (TaskSpec, Estimate, error) {
	input.ColdStart = e.Settings.ColdStart
	switch group {
	case GroupRefresh:
		input.ColdStart = e.Settings.Refresh
	case GroupRescan:
		input.ColdStart = e.Settings.Rescan
	}
	input.Concurrency = e.Settings.Concurrency
	estimate, err := EstimateScan(input, UsageDefault{})
	var missing *MissingUsageError
	if errors.As(err, &missing) {
		defaults, defaultErr := e.Defaults.Defaults(ctx, TaskMetadata, candidate.Mode())
		if defaultErr != nil {
			return TaskSpec{}, Estimate{}, defaultErr
		}
		estimate, err = EstimateScan(input, defaults)
	}
	if err != nil {
		return TaskSpec{}, Estimate{}, err
	}
	spec := TaskSpec{
		Submitter: "scratch",
		WorkKey:   candidate.Key(),
		TaskType:  TaskMetadata,
		Group:     group,
		Payload: MetadataPayload{
			CollectAvatar: slices.Contains(e.Settings.Track, TaskArchive),
			Range:         candidate.Bounds,
			ProjectIDs:    candidate.IDs,
			RecoveryRef:   candidate.RecoveryRef,
		},
		ExpectedValue:       estimate.Value,
		EstimatedUsage:      estimate.Usage,
		EstimatedDurationMS: estimate.DurationMS,
		EligibleAt:          candidate.EligibleAt,
	}
	snapshot := estimate.Snapshot
	inputs := snapshot.Inputs.(ScanEstimateInputs)
	inputs.OriginKey = candidate.OriginKey
	inputs.RetryRound = candidate.RetryRound
	snapshot.Inputs = inputs
	if err = spec.Validate(); err != nil {
		return TaskSpec{}, Estimate{}, err
	}
	return spec, snapshot, nil
}
