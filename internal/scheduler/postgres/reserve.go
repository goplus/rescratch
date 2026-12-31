package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"

	"github.com/google/uuid"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

const ReserveBatchSize = 256

type ReserveOptions struct {
	Limit   int
	Observe func(string, time.Time)
}

type observer func(string, time.Time)

func (o observer) mark(stage string, start time.Time) {
	if o != nil {
		o(stage, start)
	}
}

// ReserveReadyBatch 只按内存策略已经确定的顺序把任务推进 ready。任务行同时保存租约事实。
func (c *Core) ReserveReadyBatch(ctx context.Context, opt ReserveOptions) (int, error) {
	if opt.Limit <= 0 {
		return 0, nil
	}
	if opt.Limit > ReserveBatchSize {
		opt.Limit = ReserveBatchSize
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return 0, err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT id,payload,task_type,expires_at,COALESCE(checkpoint,'null'::jsonb),checkpoint_version
      FROM scheduler.tasks WHERE status='queued' AND eligible_at<=statement_timestamp()
      AND (retry_at IS NULL OR retry_at<=statement_timestamp())
      AND (expires_at IS NULL OR expires_at>statement_timestamp())
      ORDER BY COALESCE(due_at,eligible_at),created_at,id LIMIT $1 FOR UPDATE SKIP LOCKED`, opt.Limit)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	type picked struct {
		id         string
		payload    json.RawMessage
		kind       string
		deadline   *time.Time
		checkpoint json.RawMessage
		version    int64
	}
	var picks []picked
	for rows.Next() {
		var p picked
		if err = rows.Scan(&p.id, &p.payload, &p.kind, &p.deadline, &p.checkpoint, &p.version); err != nil {
			return 0, err
		}
		picks = append(picks, p)
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	items := make([]scheduler.ReadyItem, 0, len(picks))
	for _, p := range picks {
		if string(p.checkpoint) == "null" {
			p.checkpoint = nil
		}
		dispatchID, leaseID, attemptID := uuid.New(), uuid.New(), uuid.New()
		_, err = tx.ExecContext(ctx, `UPDATE scheduler.tasks SET status='ready',ready_sequence=nextval('scheduler.ready_sequence_seq'),ready_at=statement_timestamp(),dispatch_id=$2,lease_id=$3,attempt_id=$4,executor_id=NULL,lease_expires_at=NULL,last_report_seq=0,updated_at=statement_timestamp() WHERE id=$1`, p.id, dispatchID, leaseID, attemptID)
		if err != nil {
			return 0, err
		}
		var projectID int64
		var body struct {
			ProjectID int64 `json:"project_id"`
		}
		_ = json.Unmarshal(p.payload, &body)
		projectID = body.ProjectID
		items = append(items, scheduler.ReadyItem{ItemID: p.id, ProjectID: projectID, TaskType: p.kind, Payload: p.payload, LeaseID: leaseID.String(), DispatchID: dispatchID.String(), AttemptID: attemptID.String(), Deadline: p.deadline, Checkpoint: p.checkpoint, CheckpointVersion: p.version})
	}
	if err = tx.Commit(); err != nil {
		return 0, err
	}
	if len(items) == 0 {
		return 0, nil
	}
	if err = c.ready.Push(items...); err != nil {
		_ = c.enqueuePersistedReady(ctx)
		return 0, err
	}
	return len(items), nil
}

// reserveBatch 保留旧内部调用的形状，新的实现直接返回任务行中的派发事实。
func (c *Core) reserveBatch(ctx context.Context, opt ReserveOptions) ([]*scheduler.Delivery, error) {
	n, err := c.ReserveReadyBatch(ctx, opt)
	if err != nil || n == 0 {
		return nil, err
	}
	rows, err := c.db.QueryContext(ctx, `SELECT id,task_type,payload,expires_at,dispatch_id,lease_id,attempt_id FROM scheduler.tasks WHERE status='ready' ORDER BY ready_sequence,id LIMIT $1`, n)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*scheduler.Delivery
	for rows.Next() {
		var d scheduler.Delivery
		if err = rows.Scan(&d.Dispatch.TaskID, &d.Dispatch.TaskType, &d.Dispatch.Payload, &d.Dispatch.Deadline, &d.Dispatch.DispatchID, &d.Dispatch.LeaseID, &d.Dispatch.AttemptID); err != nil {
			return nil, err
		}
		out = append(out, &d)
	}
	return out, rows.Err()
}

func (c *Core) enqueueReady(ds []*scheduler.Delivery) error {
	items := make([]scheduler.ReadyItem, 0, len(ds))
	for _, d := range ds {
		if d == nil {
			continue
		}
		items = append(items, scheduler.ReadyItem{ItemID: d.Dispatch.TaskID, TaskType: d.Dispatch.TaskType, Payload: d.Dispatch.Payload, Deadline: d.Dispatch.Deadline, DispatchID: d.Dispatch.DispatchID, LeaseID: d.Dispatch.LeaseID, AttemptID: d.Dispatch.AttemptID})
	}
	return c.ready.Push(items...)
}

func (c *Core) enqueuePersistedReady(ctx context.Context) error {
	rows, err := c.db.QueryContext(ctx, `SELECT id,payload,task_type,lease_id,dispatch_id,attempt_id,expires_at,COALESCE(checkpoint,'null'::jsonb),checkpoint_version FROM scheduler.tasks WHERE status='ready' ORDER BY ready_sequence,id`)
	if err != nil {
		return err
	}
	defer rows.Close()
	for rows.Next() {
		var item scheduler.ReadyItem
		if err = rows.Scan(&item.ItemID, &item.Payload, &item.TaskType, &item.LeaseID, &item.DispatchID, &item.AttemptID, &item.Deadline, (*[]byte)(&item.Checkpoint), &item.CheckpointVersion); err != nil {
			return err
		}
		if string(item.Checkpoint) == "null" {
			item.Checkpoint = nil
		}
		if c.ready.Contains(item.ItemID) {
			continue
		}
		var body struct {
			ProjectID int64 `json:"project_id"`
		}
		_ = json.Unmarshal(item.Payload, &body)
		item.ProjectID = body.ProjectID
		if err = c.ready.Push(item); err != nil && !errors.Is(err, scheduler.ErrReadyItemDuplicate) {
			return err
		}
	}
	return rows.Err()
}

func (c *Core) restoreReady(ctx context.Context) error {
	c.ready.Reset()
	return c.enqueuePersistedReady(ctx)
}

// 以下类型保留给旧的内部测试和辅助文件，紧凑路径不再使用资源表。
type poolHold struct {
	ID     string     `json:"id"`
	Amount int64      `json:"amount"`
	Window *time.Time `json:"window,omitempty"`
}
type reservation struct {
	Pull   bool       `json:"pull"`
	Target api.Target `json:"target"`
	Holds  []poolHold `json:"holds"`
}
type lockedBatch struct{ tasks map[string]scheduler.Task }

func expireTasks(context.Context, *sql.Tx, []string) ([]string, error) { return nil, nil }
