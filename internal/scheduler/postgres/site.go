package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"strings"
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
	db           *sql.DB
	policy       *scheduler.Policy // 进程内 Core 的固定策略，独立站点按任务读取数据库配置
	submitter    string            // 由可信接入层绑定
	subscription string            // 本提交方的独立订阅
}

// Site 由完成身份校验的接入层构造，不能从请求正文推断授权范围。
func (c *Core) Site(submitter, subscription string) (api.Site, error) {
	return newSite(c.db, &c.policy, submitter, subscription)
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
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return zero, err
	}
	defer tx.Rollback()
	// 仅有限额的组需要串行仲裁。加锁后重读，允许管理员并发解除限额。
	var limit *int32
	const capacity = `SELECT queue_capacity FROM scheduler.scheduling_groups WHERE id=$1`
	if err = tx.QueryRowContext(ctx, capacity, spec.Group).Scan(&limit); err != nil {
		if errors.Is(err, sql.ErrNoRows) {
			return zero, &api.PermanentRejectError{Code: "UNKNOWN_GROUP", Cause: scheduler.ErrUnknownGroup}
		}
		return zero, err
	}
	if limit != nil {
		if err = tx.QueryRowContext(ctx, capacity+" FOR NO KEY UPDATE", spec.Group).Scan(&limit); err != nil {
			return zero, err
		}
	}
	store := Store{DB: tx}
	ref, err := store.RegisterTask(ctx, spec)
	if err != nil {
		if errors.Is(err, scheduler.ErrInputConflict) {
			return zero, &api.PermanentRejectError{Code: "INPUT_CONFLICT", Cause: err}
		}
		return zero, err
	}
	if ref.Reused {
		return ref, nil
	}
	policy := s.policy
	if policy == nil {
		policy, err = readSubmissionPolicy(ctx, tx, spec)
		if err != nil {
			return zero, err
		}
	}
	if err = policy.ValidateSpec(spec); err != nil {
		return zero, &api.PermanentRejectError{Code: "INVALID_TASK", Cause: err}
	}
	if limit != nil {
		var full bool
		var retryAt time.Time
		err = tx.QueryRowContext(ctx, `SELECT count(*) >= $2, statement_timestamp()+interval '1 second'
    FROM scheduler.tasks WHERE group_id=$1 AND status IN ('queued','leased','running') AND id<>$3
    AND (expires_at IS NULL OR expires_at>statement_timestamp())`, spec.Group, *limit, ref.TaskID).Scan(&full, &retryAt)
		if err != nil {
			return zero, err
		}
		if full {
			return zero, &api.QueueFullError{
				Code:      "QUEUE_FULL",
				Group:     spec.Group,
				Retryable: true,
				RetryAt:   retryAt.UTC(),
			}
		}
	}
	if err = appendEvent(ctx, tx, event{
		task:   ref.TaskID,
		kind:   "task_submitted",
		status: api.TaskQueued,
	}); err != nil {
		return zero, err
	}
	if err = tx.Commit(); err != nil {
		return zero, err
	}
	return ref, nil
}

// event 将审计字段留在内部。站点只看到任务状态、时间和授权结果。
type event struct {
	task     string         // 关联任务
	attempt  string         // 可选尝试
	executor string         // 可选节点
	kind     string         // 事件种类
	status   api.TaskStatus // 事件发生时的任务状态
	detail   any            // 可选内部审计数据
	result   api.TaskResult // 终态事件与查询共用的结果
}

func (e event) payload() ([]byte, error) {
	return json.Marshal(struct {
		Status api.TaskStatus `json:"task_status,omitempty"` // 原始任务状态
		Detail any            `json:"detail,omitempty"`      // 内部派发与节点信息
		api.TaskResult
	}{
		Status:     e.status,
		Detail:     e.detail,
		TaskResult: e.result,
	})
}

func appendEvent(ctx context.Context, tx *sql.Tx, e event) error {
	raw, err := e.payload()
	if err != nil {
		return err
	}
	// identity 的取号顺序本身不保证提交顺序。所有写入方在事务末尾串行取号，
	// 确保分页游标不会越过尚未提交的低序号事件。
	if _, err = tx.ExecContext(ctx, `SELECT pg_advisory_xact_lock('scheduler.events'::regclass::bigint)`); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `INSERT INTO scheduler.events(task_id,attempt_id,executor_id,event_type,payload,created_at,submitter)
 VALUES(NULLIF($1,'')::uuid,NULLIF($2,'')::uuid,NULLIF($3,''),$4,$5,clock_timestamp(),
 (SELECT submitter FROM scheduler.tasks WHERE id=NULLIF($1,'')::uuid))`, e.task, e.attempt, e.executor, e.kind, string(raw))
	return err
}

func (s *site) GetTask(ctx context.Context, id string) (api.TaskSnapshot, error) {
	var v api.TaskSnapshot
	if err := validateID(id); err != nil {
		return v, err
	}
	var payload []byte
	err := s.db.QueryRowContext(ctx, `SELECT t.id,t.status,e.created_at,e.payload
 FROM scheduler.tasks t LEFT JOIN LATERAL (
   SELECT created_at,payload FROM scheduler.events WHERE task_id=t.id AND payload->>'task_status'=t.status
   ORDER BY sequence DESC LIMIT 1
 ) e ON t.status IN ('expired','cancelled','failed','succeeded')
 WHERE t.submitter=$1 AND t.id=$2`, s.submitter, id).Scan(&v.TaskID, &v.Status, &v.OccurredAt, &payload)
	if err == nil && payload != nil {
		err = json.Unmarshal(payload, &v.TaskResult)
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
	var after int64
	if c.Cursor != "" {
		if err := validateID(c.Cursor); err != nil {
			return page, err
		}
		err := s.db.QueryRowContext(ctx, `SELECT e.sequence FROM scheduler.events e JOIN scheduler.tasks t ON e.task_id=t.id
   WHERE e.id=$1 AND t.submitter=$2`, c.Cursor, s.submitter).Scan(&after)
		if err != nil {
			return page, err
		}
	}
	rows, err := s.db.QueryContext(ctx, `SELECT e.id,e.task_id,e.event_type,e.created_at,e.payload
  FROM scheduler.events e JOIN scheduler.tasks t ON e.task_id=t.id
  WHERE e.submitter=$1 AND t.submitter=$1 AND e.sequence>$2 ORDER BY e.sequence LIMIT $3`, s.submitter, after, c.Limit)
	if err != nil {
		return page, err
	}
	defer rows.Close()
	page.Events = []api.Event{}
	page.NextCursor = c.Cursor
	for rows.Next() {
		var e api.Event
		var payload []byte
		if err = rows.Scan(&e.EventID, &e.TaskID, &e.EventType, &e.OccurredAt, &payload); err != nil {
			return api.EventPage{}, err
		}
		var body struct {
			Status api.TaskStatus `json:"task_status"` // 事件原始状态
			api.TaskResult
		}
		if err = json.Unmarshal(payload, &body); err != nil {
			return api.EventPage{}, err
		}
		e.TaskStatus, e.TaskResult = body.Status, body.TaskResult
		page.Events = append(page.Events, e)
		page.NextCursor = e.EventID
	}
	if err = rows.Err(); err != nil {
		return api.EventPage{}, err
	}
	return page, nil
}
