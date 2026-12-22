package discovery

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"time"
)

var (
	ErrConflict       = errors.New("discovery state conflict")
	ErrStaleCandidate = errors.New("discovery candidate changed")
	ErrCursorExpired  = errors.New("event cursor expired")
)

type Candidate struct {
	RangeID     RangeID
	Bounds      *IDRange
	SetID       SetID
	IDs         []ProjectID
	OriginKey   WorkKey
	FailureKey  WorkKey
	Reason      PendingReason
	RetryRound  RetryRound
	EligibleAt  time.Time
	RecoveryRef *RecoveryRef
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
func (c Candidate) Key() WorkKey {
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
	Kind    FeedbackKind
	WorkKey WorkKey
	Group   Group
	TaskID  TaskID
	RetryAt *time.Time
	Reason  RejectionReason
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

type MetadataResult struct {
	ProjectID      ProjectID
	ObservedAt     *time.Time
	Outcome        Outcome
	ObservationRef *ObservationRef
	ReceiptRef     *ReceiptRef
	RecoveryRef    *RecoveryRef
	ErrorCode      *ErrorCode
	IndexedNew     *bool
	Changed        *bool
	RetryAt        *time.Time
}

type ResultPage struct {
	Version    FactsVersion
	TaskID     TaskID
	Items      []MetadataResult
	NextCursor *Cursor
}
type EventPage struct {
	Events     []InboxEvent
	NextCursor *Cursor
}
type TaskSnapshot struct {
	TaskID   TaskID
	Terminal *InboxEvent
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
	Defaults(context.Context, ExecutionMode) (UsageDefault, error)
}

type Repository interface {
	RegisterRange(context.Context, IDRange) error
	SelectCandidate(context.Context, int, time.Time) (*Candidate, error)
	EstimateInput(context.Context, Candidate, time.Time) (ScanInput, error)
	Claim(context.Context, Candidate, TaskSpec, Estimate) (Submission, error)
	Waiting(context.Context) (*Submission, error)
	PrepareSend(context.Context, WorkKey, time.Time, bool) (bool, error)
	RecordFeedback(context.Context, WorkKey, Feedback, time.Time) error
	Cursor(context.Context, SubscriptionID) (EventCursor, error)
	Receive(context.Context, EventCursor, EventPage, time.Time) error
	Events(context.Context, int, *InboxEvent) ([]InboxEvent, error)
	SubmissionForTask(context.Context, TaskID) (*Submission, error)
	Unfinished(context.Context) ([]Submission, error)
	Apply(context.Context, InboxEvent, []MetadataResult, []TaskType, time.Time) error
}

type Settings struct {
	Enabled     bool
	Bounds      IDRange
	BatchSize   int
	ColdStart   Probability
	Track       []TaskType
	Concurrency Count
}

type Engine struct {
	Store        Repository
	Core         SchedulerClient
	Results      ResultReader
	Defaults     UsageDefaults
	Settings     Settings
	Subscription SubscriptionID
}

func (e Engine) Start(ctx context.Context) error {
	return e.Store.RegisterRange(ctx, e.Settings.Bounds)
}

// Step 拉取一页事件、应用已落库结果并至多提交一张单。等待由进程驱动负责。
func (e Engine) Step(ctx context.Context, now time.Time) (bool, error) {
	now = now.UTC().Truncate(time.Microsecond)
	cursor, err := e.Store.Cursor(ctx, e.Subscription)
	if err != nil {
		return false, err
	}
	page, watchErr := e.Core.WatchEvents(ctx, cursor)
	if errors.Is(watchErr, ErrCursorExpired) {
		fresh, err := e.Core.WatchEvents(ctx, EventCursor{SubscriptionID: e.Subscription})
		if err != nil {
			return false, err
		}
		// 新起点先落库，未结算任务在每轮核对，重启也不会跳过对账。
		if err = e.Store.Receive(ctx, cursor, fresh, now); err != nil {
			return false, err
		}
		watchErr = e.Reconcile(ctx, now)
	} else if watchErr == nil {
		if err = e.Store.Receive(ctx, cursor, page, now); err != nil {
			return false, err
		}
	}
	progress, applyErr := e.applyPending(ctx, now)
	submitted, submitErr := e.submit(ctx, now)
	return progress || submitted, errors.Join(watchErr, applyErr, submitErr)
}

func (e Engine) applyPending(ctx context.Context, now time.Time) (bool, error) {
	const pageSize = 100
	var after *InboxEvent
	var applyErr error
	progress := false
	failed := make(map[TaskID]bool)
	for {
		events, err := e.Store.Events(ctx, pageSize, after)
		if err != nil {
			return progress, errors.Join(applyErr, err)
		}
		for _, event := range events {
			if failed[event.TaskID] {
				continue
			}
			done, err := e.apply(ctx, event, now)
			if err != nil {
				failed[event.TaskID] = true
				applyErr = errors.Join(applyErr, fmt.Errorf("event %s: %w", event.ID, err))
				continue
			}
			progress = progress || done
		}
		if len(events) < pageSize || progress {
			return progress, applyErr
		}
		after = &events[len(events)-1]
	}
}

func (e Engine) submit(ctx context.Context, now time.Time) (bool, error) {
	waiting, err := e.Store.Waiting(ctx)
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
	candidate, err := e.Store.SelectCandidate(ctx, e.Settings.BatchSize, now)
	if err != nil || candidate == nil {
		return false, err
	}
	input, err := e.Store.EstimateInput(ctx, *candidate, now)
	if err != nil {
		return false, err
	}
	input.ColdStart = e.Settings.ColdStart
	input.Concurrency = e.Settings.Concurrency
	estimate, err := EstimateScan(input, UsageDefault{})
	var missing *MissingUsageError
	if errors.As(err, &missing) {
		defaults, defaultErr := e.Defaults.Defaults(ctx, candidate.Mode())
		if defaultErr != nil {
			return false, defaultErr
		}
		estimate, err = EstimateScan(input, defaults)
	}
	if err != nil {
		return false, err
	}
	spec := TaskSpec{Submitter: "scratch", WorkKey: candidate.Key(), TaskType: TaskMetadata, Group: GroupDiscovery, Payload: MetadataPayload{Range: candidate.Bounds, ProjectIDs: candidate.IDs, RecoveryRef: candidate.RecoveryRef}, ExpectedValue: estimate.Value, EstimatedUsage: estimate.Usage, EstimatedDurationMS: estimate.DurationMS, EligibleAt: candidate.EligibleAt}
	snapshot := estimate.Snapshot
	inputs := snapshot.Inputs.(ScanEstimateInputs)
	inputs.OriginKey = candidate.OriginKey
	inputs.RetryRound = candidate.RetryRound
	snapshot.Inputs = inputs
	if err = spec.Validate(); err != nil {
		return false, err
	}
	sub, err := e.Store.Claim(ctx, *candidate, spec, snapshot)
	if errors.Is(err, ErrStaleCandidate) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	f, err := e.Core.SubmitTask(ctx, sub.Spec)
	if err != nil {
		return true, err
	}
	if err = f.Validate(sub.Spec); err != nil {
		return true, err
	}
	return true, e.Store.RecordFeedback(ctx, sub.WorkKey, f, now)
}

// Reconcile 补收未结算任务的终态。定期调用，事件订阅故障时仍可恢复。
func (e Engine) Reconcile(ctx context.Context, now time.Time) error {
	pending, err := e.Store.Unfinished(ctx)
	if err != nil {
		return err
	}
	var failures error
	for _, s := range pending {
		if err := ctx.Err(); err != nil {
			return errors.Join(failures, err)
		}
		if s.TaskID != nil {
			if err := e.reconcileTask(ctx, *s.TaskID, now); err != nil {
				failures = errors.Join(failures, fmt.Errorf("task %s: %w", *s.TaskID, err))
			}
		}
	}
	return failures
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
	cursor, err := e.Store.Cursor(ctx, e.Subscription)
	if err != nil {
		return err
	}
	return e.Store.Receive(ctx, cursor, EventPage{Events: []InboxEvent{event}, NextCursor: cursor.NextCursor}, now)
}

func (e Engine) apply(ctx context.Context, event InboxEvent, now time.Time) (bool, error) {
	sub, err := e.Store.SubmissionForTask(ctx, event.TaskID)
	if err != nil || sub == nil {
		return false, err
	}
	payload, ok := sub.Spec.Payload.(MetadataPayload)
	if !ok {
		return false, fmt.Errorf("unsupported discovery result task")
	}
	ids := payload.ProjectIDs
	if payload.Range != nil {
		if payload.Range.High-payload.Range.Low >= 1_000_000 {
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
			items = append(items, MetadataResult{ProjectID: id, Outcome: OutcomeUnknown, ErrorCode: event.Facts.ErrorCode})
		}
	} else {
		var cursor *Cursor
		visited := map[Cursor]bool{}
		for {
			p, err := e.Results.ReadResult(ctx, *event.ResultRef, cursor, 1000)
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
	if err := ValidateResults(ids, items); err != nil {
		return false, err
	}
	return true, e.Store.Apply(ctx, event, items, e.Settings.Track, now)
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
		switch item.Outcome {
		case OutcomeSaved, OutcomeUnchanged:
			if item.ObservedAt == nil || item.ObservedAt.IsZero() || item.ObservationRef == nil || *item.ObservationRef == "" || item.ReceiptRef == nil || *item.ReceiptRef == "" || item.IndexedNew == nil {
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
		if item.RecoveryRef != nil && *item.RecoveryRef == "" {
			return fmt.Errorf("empty recovery reference")
		}
	}
	return nil
}
