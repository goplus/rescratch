package coreclient

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	executorapi "github.com/goplus/rescratch/api/executor"
	schedulerapi "github.com/goplus/rescratch/api/scheduler"
	d "github.com/goplus/rescratch/internal/discovery"
)

type ResultClient interface {
	ReadResult(context.Context, executorapi.ResultRef, *executorapi.Cursor, int) (executorapi.ResultPage, error)
}

// Client adapts Scheduler Core to Discovery. ResultClient is deliberately separate:
// Core returns an opaque result_ref, while a site adapter reads its result store.
type Client struct {
	Site    schedulerapi.ConfiguredSite
	Results ResultClient
}

func (c Client) Refill(ctx context.Context, g d.Group, window time.Duration) (d.Supply, bool) {
	reader, ok := c.Site.(schedulerapi.GroupReader)
	if !ok {
		return d.Supply{}, false
	}
	v, err := reader.GetGroupStatus(ctx, string(g), window)
	if err != nil {
		return d.Supply{}, false
	}
	return d.Supply{Ready: v.Selectable, Remaining: v.Remaining, Dispatched: v.Dispatched, Paused: v.Paused != "", RetryAt: v.RetryAt}, true
}

func (c Client) SubmitTask(ctx context.Context, s d.TaskSpec) (d.Feedback, error) {
	if c.Site == nil {
		return d.Feedback{}, errors.New("missing scheduler site")
	}
	payload, err := payloadOut(s.Payload)
	if err != nil {
		return d.Feedback{}, fmt.Errorf("marshal discovery task payload: %w", err)
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return d.Feedback{}, fmt.Errorf("marshal discovery task payload: %w", err)
	}
	ref, err := c.Site.SubmitTask(ctx, schedulerapi.TaskSpec{Submitter: string(s.Submitter), WorkKey: string(s.WorkKey), TaskType: string(s.TaskType), Group: string(s.Group), Payload: data, ExpectedValue: int64(s.ExpectedValue), EstimatedUsage: usageOut(s.EstimatedUsage), EstimatedDurationMS: durationOut(s.EstimatedDurationMS), EligibleAt: s.EligibleAt, DueAt: s.DueAt, ExpiresAt: s.ExpiresAt})
	if err != nil {
		var full *schedulerapi.QueueFullError
		if errors.As(err, &full) {
			retry := full.RetryAt
			return d.Feedback{Kind: d.QueueFull, WorkKey: s.WorkKey, Group: s.Group, RetryAt: &retry}, nil
		}
		var rejected *schedulerapi.PermanentRejectError
		if errors.As(err, &rejected) {
			return d.Feedback{Kind: d.Rejected, WorkKey: s.WorkKey, Group: s.Group, Reason: d.RejectionReason(rejected.Code)}, nil
		}
		return d.Feedback{}, err
	}
	return d.Feedback{Kind: d.Accepted, WorkKey: s.WorkKey, Group: s.Group, TaskID: d.TaskID(ref.TaskID)}, nil
}
func (c Client) GetTask(ctx context.Context, id d.TaskID) (d.TaskSnapshot, error) {
	v, err := c.Site.GetTask(ctx, string(id))
	if err != nil {
		return d.TaskSnapshot{}, err
	}
	out := d.TaskSnapshot{TaskID: d.TaskID(v.TaskID)}
	if v.OccurredAt == nil {
		return out, nil
	}
	status := d.TerminalStatus(v.Status)
	if !status.Valid() {
		return d.TaskSnapshot{}, fmt.Errorf("unsupported scheduler terminal status %q", v.Status)
	}
	out.Terminal = &d.InboxEvent{ID: d.EventID("scheduler:" + v.TaskID + ":" + v.OccurredAt.UTC().Format(time.RFC3339Nano)), TaskID: d.TaskID(v.TaskID), TaskStatus: status, ResultRef: stringPtrResult(v.ResultRef), Facts: d.EventFacts{Version: 1, OccurredAt: v.OccurredAt.UTC(), ActualUsage: usageIn(v.ActualUsage), ActualDurationMS: durationIn(v.ActualDurationMS), ErrorCode: errorCodeIn(v.ErrorCode)}}
	return out, nil
}
func (c Client) WatchEvents(ctx context.Context, cursor d.EventCursor) (d.EventPage, error) {
	page, err := c.Site.WatchEvents(ctx, schedulerapi.EventCursor{SubscriptionID: string(cursor.SubscriptionID), Cursor: cursorValue(cursor.NextCursor), Limit: 100})
	if errors.Is(err, schedulerapi.ErrCursorExpired) {
		return d.EventPage{}, d.ErrCursorExpired
	}
	if err != nil {
		return d.EventPage{}, err
	}
	out := d.EventPage{NextCursor: cursorIn(page.NextCursor)}
	for _, e := range page.Events {
		status := d.TerminalStatus(e.TaskStatus)
		if e.TaskStatus == schedulerapi.TaskQueued || e.TaskStatus == schedulerapi.TaskLeased || e.TaskStatus == schedulerapi.TaskRunning {
			continue
		}
		out.Events = append(out.Events, d.InboxEvent{ID: d.EventID(e.EventID), TaskID: d.TaskID(e.TaskID), TaskStatus: status, ResultRef: stringPtrResult(e.ResultRef), Facts: d.EventFacts{Version: 1, OccurredAt: e.OccurredAt.UTC(), ActualUsage: usageIn(e.ActualUsage), ActualDurationMS: durationIn(e.ActualDurationMS), ErrorCode: errorCodeIn(e.ErrorCode)}})
	}
	return out, nil
}
func (c Client) ReadResult(ctx context.Context, ref d.ResultRef, cursor *d.Cursor, limit int) (d.ResultPage, error) {
	if c.Results == nil {
		return d.ResultPage{}, errors.New("missing discovery result client")
	}
	page, err := c.Results.ReadResult(ctx, executorapi.ResultRef(ref), cursorOut(cursor), limit)
	if err != nil {
		return d.ResultPage{}, err
	}
	return resultPageIn(page), nil
}
func (c Client) Defaults(ctx context.Context, task d.TaskType, _ d.ExecutionMode) (d.UsageDefault, error) {
	if c.Site == nil {
		return d.UsageDefault{}, errors.New("missing scheduler site")
	}
	defaults, err := c.Site.GetUsageDefaults(ctx, string(task))
	if err != nil {
		return d.UsageDefault{}, err
	}
	usage := usageIn(defaults.Usage)
	if usage == nil || defaults.BaseObjects != 1 || defaults.Version == "" {
		return d.UsageDefault{}, fmt.Errorf("invalid usage defaults for %s", task)
	}
	return d.UsageDefault{Version: d.RuleVersion(defaults.Version), TaskType: task, BaseObjects: 1, Usage: *usage}, nil
}
func usageOut(u d.Usage) schedulerapi.ResourceVector {
	out := schedulerapi.ResourceVector{}
	if u.HTTPRequests != nil {
		out[schedulerapi.HTTPRequests] = int64(*u.HTTPRequests)
	}
	if u.DownloadBytes != nil {
		out[schedulerapi.DownloadBytes] = int64(*u.DownloadBytes)
	}
	if u.UploadBytes != nil {
		out[schedulerapi.UploadBytes] = int64(*u.UploadBytes)
	}
	if u.WorkerMS != nil {
		out[schedulerapi.WorkerMS] = int64(*u.WorkerMS)
	}
	return out
}
func usageIn(v schedulerapi.ResourceVector) *d.Usage {
	if v == nil {
		return nil
	}
	out := d.Usage{}
	if n, ok := v[schedulerapi.HTTPRequests]; ok {
		x := d.RequestCount(n)
		out.HTTPRequests = &x
	}
	if n, ok := v[schedulerapi.DownloadBytes]; ok {
		x := d.ByteCount(n)
		out.DownloadBytes = &x
	}
	if n, ok := v[schedulerapi.UploadBytes]; ok {
		x := d.ByteCount(n)
		out.UploadBytes = &x
	}
	if n, ok := v[schedulerapi.WorkerMS]; ok {
		x := d.Milliseconds(n)
		out.WorkerMS = &x
	}
	return &out
}
func durationOut(v *d.Milliseconds) *int64 {
	if v == nil {
		return nil
	}
	n := int64(*v)
	return &n
}
func durationIn(v *int64) *d.Milliseconds {
	if v == nil {
		return nil
	}
	n := d.Milliseconds(*v)
	return &n
}
func errorCodeIn(v string) *d.ErrorCode {
	if v == "" {
		return nil
	}
	x := d.ErrorCode(v)
	return &x
}
func stringPtrResult(v string) *d.ResultRef {
	if v == "" {
		return nil
	}
	x := d.ResultRef(v)
	return &x
}
func cursorValue(v *d.Cursor) string {
	if v == nil {
		return ""
	}
	return string(*v)
}
func cursorIn(v string) *d.Cursor {
	if v == "" {
		return nil
	}
	x := d.Cursor(v)
	return &x
}
