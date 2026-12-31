package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
	scheduler "github.com/goplus/rescratch/internal/scheduler"
)

var ErrInvalidID = errors.New("invalid scheduler UUID")

func validateID(id string) error {
	if _, err := uuid.Parse(id); err != nil || len(id) != 36 {
		return ErrInvalidID
	}
	return nil
}

type site struct {
	notify           func(int)
	resultMu         sync.Mutex
	afterTime, until time.Time
	afterID          string
	db               *sql.DB
	policy           *scheduler.Policy
	submitter        string
	subscription     string
}

func (c *Core) Site(submitter, subscription string) (api.ConfiguredSite, error) {
	s, err := newSite(c.db, &c.policy, submitter, subscription)
	if err != nil {
		return nil, err
	}
	s.notify = c.noteQueued
	return s, nil
}

func newSite(db *sql.DB, policy *scheduler.Policy, submitter, subscription string) (*site, error) {
	if db == nil {
		return nil, errors.New("missing scheduler database")
	}
	if strings.TrimSpace(submitter) == "" || strings.TrimSpace(subscription) == "" {
		return nil, errors.New("missing site identity")
	}
	return &site{db: db, policy: policy, submitter: submitter, subscription: subscription}, nil
}

func (s *site) SubmitTask(ctx context.Context, spec api.TaskSpec) (api.TaskRef, error) {
	var zero api.TaskRef
	if spec.Submitter != s.submitter {
		return zero, &api.PermanentRejectError{Code: "PERMISSION_DENIED", Cause: errors.New("submitter mismatch")}
	}
	if s.policy != nil {
		if err := s.policy.ValidateSpec(spec); err != nil {
			return zero, &api.PermanentRejectError{Code: "INVALID_TASK", Cause: err}
		}
	}
	// 旧站点的区间和 ID 列表没有单件 project_id，保留原交接路径。
	var fields map[string]json.RawMessage
	if projectTask(spec.TaskType) {
		_ = json.Unmarshal(spec.Payload, &fields)
	}
	if fields["project_id"] == nil {
		ref, err := (Store{DB: s.db}).RegisterTask(ctx, spec)
		if errors.Is(err, scheduler.ErrInputConflict) {
			return zero, &api.PermanentRejectError{Code: "INPUT_CONFLICT", Cause: err}
		}
		if err == nil && !ref.Reused && s.notify != nil {
			s.notify(1)
		}
		return ref, err
	}
	// 单件作品与批量入口共享容量、互斥和重放检查。
	resp, err := s.BatchSubmit(ctx, api.BatchSubmitRequest{Group: spec.Group, TaskType: spec.TaskType, Items: []api.BatchSubmitTask{{
		WorkKey: spec.WorkKey, DedupeKey: spec.DedupeKey, Payload: spec.Payload, ExpectedValue: spec.ExpectedValue, EstimatedUsage: spec.EstimatedUsage,
		EstimatedDurationMS: spec.EstimatedDurationMS, EligibleAt: spec.EligibleAt, DueAt: spec.DueAt, ExpiresAt: spec.ExpiresAt,
	}}})
	if err != nil {
		return zero, err
	}
	item := resp.Items[0]
	switch item.Status {
	case "accepted", "reused":
		return api.TaskRef{TaskID: item.TaskID, WorkKey: item.WorkKey, Reused: item.Status == "reused"}, nil
	case "already_acked":
		return zero, &api.PermanentRejectError{Code: "ALREADY_ACKED"}
	}
	if item.Retryable {
		return zero, &api.QueueFullError{Group: spec.Group, Code: item.Code, Retryable: true, RetryAt: time.Now().UTC().Add(time.Second)}
	}
	reject := &api.PermanentRejectError{Code: item.Code}
	if item.Code == "INPUT_CONFLICT" {
		reject.Cause = scheduler.ErrInputConflict
	}
	return zero, reject
}

func (s *site) GetTask(ctx context.Context, id string) (api.TaskSnapshot, error) {
	var v api.TaskSnapshot
	if err := validateID(id); err != nil {
		return v, err
	}
	var result, payload []byte
	var usage []byte
	err := s.db.QueryRowContext(ctx, `SELECT id,work_key,task_type,group_id,payload,status,finished_at,actual_usage,coalesce(result_ref,''),coalesce(error_code,''),result,duration_ms
      FROM scheduler.tasks WHERE submitter=$1 AND id=$2 AND result_accepted_at IS NULL`, s.submitter, id).Scan(
		&v.TaskID, &v.WorkKey, &v.TaskType, &v.Group, &payload, &v.Status, &v.OccurredAt, &usage, &v.ResultRef, &v.ErrorCode, &result, &v.ActualDurationMS)
	v.Payload = json.RawMessage(payload)
	if err == nil && usage != nil {
		err = json.Unmarshal(usage, &v.ActualUsage)
	}
	if err == nil && result != nil {
		v.Facts = json.RawMessage(result)
	}
	return v, err
}

func (s *site) WatchEvents(ctx context.Context, c api.EventCursor) (api.EventPage, error) {
	var page api.EventPage
	if c.SubscriptionID != s.subscription || c.Limit < 0 || c.Limit > 1000 {
		return page, errors.New("invalid scheduler subscription or page size")
	}
	if c.Limit == 0 {
		c.Limit = 100
	}
	var after time.Time
	if c.Cursor != "" {
		if err := validateID(c.Cursor); err != nil {
			return page, err
		}
		if err := s.db.QueryRowContext(ctx, `SELECT updated_at FROM scheduler.tasks WHERE id=$1 AND submitter=$2`, c.Cursor, s.submitter).Scan(&after); err != nil {
			return page, err
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT id,status,updated_at,actual_usage,coalesce(result_ref,''),coalesce(error_code,''),result,duration_ms
      FROM scheduler.tasks WHERE submitter=$1 AND result_accepted_at IS NULL AND updated_at>$2 ORDER BY updated_at,id LIMIT $3`, s.submitter, after, c.Limit)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	page.Events = []api.Event{}
	page.NextCursor = c.Cursor
	for rows.Next() {
		var e api.Event
		var status api.TaskStatus
		var result []byte
		var usage []byte
		if err = rows.Scan(&e.EventID, &status, &e.OccurredAt, &usage, &e.ResultRef, &e.ErrorCode, &result, &e.ActualDurationMS); err != nil {
			return api.EventPage{}, err
		}
		if err = json.Unmarshal(usage, &e.ActualUsage); err != nil {
			return api.EventPage{}, err
		}
		e.TaskID, e.EventType, e.TaskStatus = e.EventID, "task_"+string(status), status
		e.Facts = json.RawMessage(result)
		page.Events = append(page.Events, e)
		page.NextCursor = e.EventID
	}
	return page, rows.Err()
}

// 旧事件结构仅供尚未迁移的内部辅助代码编译。紧凑库不再写入事件表。
type event struct {
	task, attempt, executor, kind string
	status                        api.TaskStatus
	detail                        any
	result                        api.TaskResult
}

func (e event) payload() ([]byte, error) {
	return json.Marshal(struct {
		Status api.TaskStatus `json:"task_status,omitempty"`
		Detail any            `json:"detail,omitempty"`
		api.TaskResult
	}{e.status, e.detail, e.result})
}
func appendEvent(context.Context, *sql.Tx, event) error { return nil }
