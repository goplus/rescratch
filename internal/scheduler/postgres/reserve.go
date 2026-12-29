package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"log/slog"
	"slices"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

// 同一调度范围先锁计数行，随后按任务、组、节点、池 ID 顺序复核。
// 此事务不调用 Executor。任何写入失败都丢弃派生索引，由下轮从已提交行重建。
func (c *Core) Reserve(ctx context.Context) (*scheduler.Delivery, error) {
	return c.ReserveOn(ctx, nil)
}

// ReserveOn 在初选和加锁复核时使用同一份可用会话清单。nil 沿用数据库心跳策略。
func (c *Core) ReserveOn(ctx context.Context, sessions map[string]string) (delivery *scheduler.Delivery, err error) {
	return c.ReserveTimed(ctx, sessions, nil)
}

// ReserveTimed 单独测量带行锁的 SQL 耗时，包含数据库往返及锁等待。
func (c *Core) ReserveTimed(ctx context.Context, sessions map[string]string, observe func(string, time.Time)) (delivery *scheduler.Delivery, err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	start := time.Now()
	state, err := c.lockState(ctx, tx)
	if observe != nil {
		observe("lock_state", start)
	}
	if err != nil {
		return nil, err
	}
	due, err := windowsDue(ctx, tx)
	if err != nil {
		return nil, err
	}
	if due {
		if err = rollWindows(ctx, tx); err != nil {
			return nil, err
		}
	}
	// 从更新派生索引起才需要在失败时重建，等待状态锁失败不影响缓存。
	defer func() {
		if err != nil {
			c.queue = nil
		}
	}()
	if err = c.refresh(ctx, tx); err != nil {
		return nil, err
	}
	r, err := readRound(ctx, tx, state, sessions)
	if err != nil {
		return nil, err
	}
	selection, err := c.queue.Next(r)
	if err != nil {
		return nil, err
	}
	logMissing(ctx, selection)
	// 先锁定过期记录，再在事务末尾按提交顺序写事件。
	expired, err := expireTasks(ctx, tx, selection.Expired)
	if err != nil {
		return nil, err
	}
	var send *event
	if selection.Choice != nil {
		delivery, send, err = c.claim(ctx, tx, state, selection.Choice, &expired, sessions, observe)
		if err != nil {
			return nil, err
		}
	}
	for _, id := range expired {
		usage, err := totalUsage(ctx, tx, id)
		if err != nil {
			return nil, err
		}
		if err = appendEvent(ctx, tx, event{task: id, kind: "task_expired", status: api.TaskExpired, result: api.TaskResult{ActualUsage: usage}}); err != nil {
			return nil, err
		}
	}
	if send != nil {
		if err = appendEvent(ctx, tx, *send); err != nil {
			return nil, err
		}
	}
	if err = tx.Commit(); err != nil {
		// 连接可能在数据库提交后中断。调用方须保留 ID 核实提交结果。
		return delivery, err
	}
	if delivery != nil {
		c.queue.Remove(delivery.Dispatch.TaskID)
	}
	return delivery, nil
}

func logMissing(ctx context.Context, s scheduler.Selection) {
	if len(s.Missing) > 0 {
		slog.WarnContext(ctx, "scheduler window usage missing", "tasks", s.Missing, "truncated", s.MissingTruncated)
	}
}

func expireTasks(ctx context.Context, tx *sql.Tx, ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	var expired []string
	err := each(ctx, tx, `UPDATE scheduler.tasks t SET status='expired',updated_at=clock_timestamp()
  WHERE id=ANY($1::uuid[]) AND status='queued' AND expires_at<=clock_timestamp()
  AND NOT EXISTS (SELECT 1 FROM scheduler.task_attempts a WHERE a.task_id=t.id AND a.settled_at IS NULL)
  RETURNING id`, func(row scanner) error {
		var id string
		if err := row.Scan(&id); err != nil {
			return err
		}
		expired = append(expired, id)
		return nil
	}, pq.Array(ids))
	return expired, err
}

type poolHold struct {
	ID     string     `json:"id"`               // 锁定的共享池
	Amount int64      `json:"amount"`           // 周期累计量、共享名额或零
	Window *time.Time `json:"window,omitempty"` // 原始预算窗口
}
type reservation struct {
	Target api.Target `json:"target"` // 重启后仍查询派发时的原会话
	Holds  []poolHold `json:"holds"`  // 包括仅用于限速的池
}

func lockResources(ctx context.Context, tx *sql.Tx, group, node string, pools []string) error {
	var id string
	if err := tx.QueryRowContext(ctx, `SELECT id FROM scheduler.scheduling_groups WHERE id=$1 FOR NO KEY UPDATE`, group).Scan(&id); err != nil {
		return err
	}
	if err := tx.QueryRowContext(ctx, `SELECT id FROM scheduler.executors WHERE id=$1 FOR NO KEY UPDATE`, node).Scan(&id); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `SELECT id FROM scheduler.resource_pools WHERE id=ANY($1) ORDER BY id FOR NO KEY UPDATE`, pq.Array(pools)); err != nil {
		return err
	}
	return nil
}

func (c *Core) claim(ctx context.Context, tx *sql.Tx, state scheduler.SchedulerState, pick *scheduler.Choice, expired *[]string, sessions map[string]string, observe func(string, time.Time)) (*scheduler.Delivery, *event, error) {
	start := time.Now()
	task, err := scanTask(tx.QueryRowContext(ctx, selectTask+` WHERE id=$1 FOR NO KEY UPDATE`, pick.TaskID))
	if err != nil {
		return nil, nil, err
	}
	if task.Status != api.TaskQueued {
		c.queue.Remove(task.ID)
		return nil, nil, nil
	}
	profile := c.policy.Types[task.Spec.TaskType]
	if err = lockResources(ctx, tx, task.Spec.Group, pick.ExecutorID, profile.ResourcePoolIDs); err != nil {
		return nil, nil, err
	}
	if observe != nil {
		observe("lock_resources", start)
	}
	// 等待行锁期间可能发生心跳失效、缩容或冷却。锁后重读并沿用 PR2 的全部规则。
	if !c.indexTask(ctx, task, c.forecasts[task.Spec.TaskType]) {
		return nil, nil, nil
	}
	r, err := readRound(ctx, tx, state, sessions)
	if err != nil {
		return nil, nil, err
	}
	checked, err := c.queue.Next(r)
	if err != nil {
		return nil, nil, err
	}
	logMissing(ctx, checked)
	more, err := expireTasks(ctx, tx, checked.Expired)
	if err != nil {
		return nil, nil, err
	}
	*expired = append(*expired, more...)
	ch := checked.Choice
	if ch == nil || ch.TaskID != task.ID || ch.ExecutorID != pick.ExecutorID {
		return nil, nil, nil
	}
	node, err := (Store{DB: tx}).Executor(ctx, ch.ExecutorID)
	if err != nil {
		return nil, nil, err
	}
	ref := reservation{Target: api.Target{
		ExecutorID: node.ID,
		SessionID:  *node.SessionID,
		Endpoint:   node.Endpoint,
	}}
	d := api.Dispatch{
		TaskID:          task.ID,
		TaskType:        task.Spec.TaskType,
		Payload:         task.Spec.Payload,
		Deadline:        task.Spec.ExpiresAt,
		EffectiveUsage:  ch.Effective.Usage,
		ReservedUsage:   make(api.ResourceVector),
		ResourcePoolIDs: slices.Clone(profile.ResourcePoolIDs),
	}
	for _, id := range profile.ResourcePoolIDs {
		pool := r.Pools[id]
		hold := poolHold{ID: id, Window: pool.WindowStartedAt}
		switch pool.Mode {
		case "window":
			hold.Amount = d.EffectiveUsage[pool.Resource]
			d.ReservedUsage[pool.Resource] = hold.Amount
			if hold.Window == nil {
				hold.Window = &r.Now
			}
		case "concurrency":
			hold.Amount = 1
		}
		ref.Holds = append(ref.Holds, hold)
		if pool.Mode == "rate" {
			continue
		}
		_, err = tx.ExecContext(ctx, `UPDATE scheduler.resource_pools SET reserved=reserved+$2,
     window_started_at=COALESCE(window_started_at,$3::timestamptz),
     window_ends_at=COALESCE(window_ends_at,$3::timestamptz+window_ms*interval '1 millisecond'),
     updated_at=clock_timestamp() WHERE id=$1`, id, hold.Amount, hold.Window)
		if err != nil {
			return nil, nil, err
		}
	}
	if err = insertAttempt(ctx, tx, ch, &d, ref, c.policy.LeaseTTL); err != nil {
		return nil, nil, err
	}
	audit := event{
		task:     task.ID,
		attempt:  d.AttemptID,
		executor: node.ID,
		kind:     "attempt_dispatched",
		status:   api.TaskLeased,
		detail: map[string]any{"dispatch_id": d.DispatchID, "tier": ch.Tier, "jump": ch.Jump,
			"heartbeat_sequence": node.LatestSnapshot.Sequence, "load": ch.Load, "slot_ms": ch.Effective.DurationMS},
	}
	return &scheduler.Delivery{Target: ref.Target, Dispatch: d, State: api.Unknown}, &audit, nil
}

func insertAttempt(ctx context.Context, tx *sql.Tx, ch *scheduler.Choice, d *api.Dispatch, ref reservation, ttl time.Duration) error {
	effective, err := json.Marshal(d.EffectiveUsage)
	if err != nil {
		return err
	}
	reserved, err := json.Marshal(d.ReservedUsage)
	if err != nil {
		return err
	}
	refs, err := json.Marshal(ref)
	if err != nil {
		return err
	}
	err = tx.QueryRowContext(ctx, `WITH last_attempt AS (
        SELECT attempt_no,checkpoint,checkpoint_version FROM scheduler.task_attempts
        WHERE task_id=$1 ORDER BY attempt_no DESC LIMIT 1
    ) INSERT INTO scheduler.task_attempts
        (task_id,attempt_no,executor_id,dispatch_id,lease_id,status,effective_usage,effective_duration_ms,
         reserved_usage,reservation_refs,lease_expires_at,checkpoint,checkpoint_version)
    SELECT $1,COALESCE(a.attempt_no,0)+1,$2,gen_random_uuid(),gen_random_uuid(),'created',$3,$4,$5,$6,
        clock_timestamp()+$7*interval '1 microsecond',a.checkpoint,COALESCE(a.checkpoint_version,0)
    FROM (VALUES (1)) seed LEFT JOIN last_attempt a ON true
    RETURNING id,dispatch_id,lease_id,lease_expires_at,checkpoint,checkpoint_version`,
		d.TaskID, ch.ExecutorID, string(effective), ch.Effective.DurationMS, string(reserved), string(refs), ttl.Microseconds()).
		Scan(&d.AttemptID, &d.DispatchID, &d.LeaseID, &d.LeaseExpiresAt, (*[]byte)(&d.Checkpoint), &d.CheckpointVersion)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE scheduler.tasks SET status='leased',retry_at=NULL,updated_at=clock_timestamp()
  WHERE id=$1 AND status='queued' AND eligible_at<=clock_timestamp() AND (retry_at IS NULL OR retry_at<=clock_timestamp()) AND (expires_at IS NULL OR expires_at>clock_timestamp())`, d.TaskID)
	if err != nil {
		return err
	}
	if n, err := result.RowsAffected(); err != nil {
		return err
	} else if n != 1 {
		return errors.New("task no longer eligible")
	}
	if _, err = tx.ExecContext(ctx, `UPDATE scheduler.scheduling_groups SET fairness_reserved_usage=fairness_reserved_usage+$2,
   updated_at=clock_timestamp() WHERE id=$1`, ch.GroupID, ch.Effective.DurationMS); err != nil {
		return err
	}
	_, err = tx.ExecContext(ctx, `UPDATE scheduler.scheduler_state SET normal_dispatch_count=$1,emergency_credit=$2,
   updated_at=clock_timestamp() WHERE scope_id='default'`, ch.NextState.NormalDispatchCount, ch.NextState.EmergencyCredit)
	return err
}
