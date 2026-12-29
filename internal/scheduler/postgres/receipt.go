package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

var _ scheduler.Outbox = (*Core)(nil)

// dispatchRecord 只依赖派发时保存的引用，后续注册或类型配置变化不改变旧预留。
type dispatchRecord struct {
	scheduler.Delivery
	settled  bool       // 尝试是否已结算
	resumed  bool       // 本次派发是否从上次尝试的断点开始
	group    string     // 原计费组
	duration int64      // 预留的执行位毫秒
	holds    []poolHold // 按原池和窗口释放
}

const dispatchRows = `SELECT a.id,a.task_id,a.dispatch_id,a.lease_id,a.lease_expires_at,t.task_type,t.payload,t.expires_at,
 a.effective_usage,a.reserved_usage,a.reservation_refs,t.group_id,a.effective_duration_ms,a.status,a.error_code,a.checkpoint,a.checkpoint_version,
 a.settled_at IS NOT NULL, EXISTS(SELECT 1 FROM scheduler.task_attempts prev
 WHERE prev.task_id=a.task_id AND prev.attempt_no=a.attempt_no-1 AND prev.checkpoint IS NOT NULL)
 FROM scheduler.task_attempts a JOIN scheduler.tasks t ON t.id=a.task_id WHERE `

const selectDispatch = dispatchRows + `a.dispatch_id=$1`

func readDispatch(row scanner) (dispatchRecord, error) {
	var v dispatchRecord
	d := &v.Dispatch
	var effective, reserved, refs, payload []byte
	var state string
	var code *string
	err := row.Scan(&d.AttemptID, &d.TaskID, &d.DispatchID, &d.LeaseID, &d.LeaseExpiresAt, &d.TaskType, &payload, &d.Deadline,
		&effective, &reserved, &refs, &v.group, &v.duration, &state, &code, (*[]byte)(&d.Checkpoint), &d.CheckpointVersion, &v.settled, &v.resumed)
	if err != nil {
		return v, err
	}
	d.Payload = payload
	var ref reservation
	if err = json.Unmarshal(refs, &ref); err != nil {
		return v, err
	}
	if err = json.Unmarshal(effective, &d.EffectiveUsage); err != nil {
		return v, err
	}
	if err = json.Unmarshal(reserved, &d.ReservedUsage); err != nil {
		return v, err
	}
	v.Target, v.holds = ref.Target, ref.Holds
	for _, h := range v.holds {
		d.ResourcePoolIDs = append(d.ResourcePoolIDs, h.ID)
	}
	switch {
	case state == "created" || state == "unknown":
		v.State = api.Unknown
	case state == "failed" && code != nil && *code == "DISPATCH_REJECTED":
		v.State = api.Rejected
	default:
		v.State = api.Accepted
	}
	return v, nil
}

func (c *Core) Lookup(ctx context.Context, id string) (*scheduler.Delivery, error) {
	if err := validateID(id); err != nil {
		return nil, err
	}
	v, err := readDispatch(c.db.QueryRowContext(ctx, selectDispatch, id))
	if err != nil {
		return nil, err
	}
	return &v.Delivery, nil
}

// Record 只处理是否受理。重复或迟到的确认不能逆转已确定的受理结果。
func (c *Core) Record(ctx context.Context, id string, status api.Disposition) (api.Disposition, error) {
	result, _, err := c.record(ctx, id, status)
	return result, err
}

// 对账时在尝试行锁内核实终态，已结算的尝试不再查询最终回执。
func (c *Core) record(ctx context.Context, id string, status api.Disposition) (api.Disposition, bool, error) {
	if err := validateID(id); err != nil {
		return api.Unknown, false, err
	}
	if status != api.Accepted && status != api.Rejected && status != api.Unknown {
		return api.Unknown, false, errors.New("invalid dispatch disposition")
	}
	tx, err := c.db.BeginTx(ctx, nil)
	if err != nil {
		return api.Unknown, false, err
	}
	defer tx.Rollback()
	// 拒单释放要与预算窗口切换串行，其他回执只需锁住对应任务与尝试。
	if status == api.Rejected {
		if _, err = c.lockState(ctx, tx); err != nil {
			return api.Unknown, false, err
		}
	} else if _, err = c.guardEpoch(ctx, tx); err != nil {
		return api.Unknown, false, err
	}
	v, err := readDispatch(tx.QueryRowContext(ctx, selectDispatch+` FOR NO KEY UPDATE OF t,a`, id))
	if err != nil {
		return api.Unknown, false, err
	}
	if v.State != api.Unknown {
		return v.State, v.settled, nil
	}
	e := event{
		task:     v.Dispatch.TaskID,
		attempt:  v.Dispatch.AttemptID,
		executor: v.Target.ExecutorID,
		kind:     "dispatch_" + string(status),
		status:   api.TaskLeased,
		detail:   map[string]string{"dispatch_id": id},
	}
	if status == api.Rejected {
		if err = releaseRejected(ctx, tx, v); err != nil {
			return api.Unknown, false, err
		}
		e.status = api.TaskQueued
	} else {
		res, err := tx.ExecContext(ctx, `UPDATE scheduler.task_attempts SET status=$2 WHERE dispatch_id=$1 AND status<>$2`, id, status)
		if err != nil {
			return api.Unknown, false, err
		}
		if n, err := res.RowsAffected(); err != nil {
			return api.Unknown, false, err
		} else if n == 0 {
			return status, status == api.Rejected, nil
		}
	}
	if status != api.Unknown {
		if _, err = tx.ExecContext(ctx, `UPDATE scheduler.events SET published_at=clock_timestamp()
    WHERE task_id=$2 AND attempt_id=$1 AND event_type='attempt_dispatched' AND published_at IS NULL`, e.attempt, e.task); err != nil {
			return api.Unknown, false, err
		}
	}
	if err = appendEvent(ctx, tx, e); err != nil {
		return api.Unknown, false, err
	}
	if err = tx.Commit(); err != nil {
		return api.Unknown, false, err
	}
	return status, status == api.Rejected, nil
}

func requireRelease(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n != 1 {
		return errors.New("dispatch reservation mismatch")
	}
	return nil
}

func releaseRejected(ctx context.Context, tx *sql.Tx, v dispatchRecord) error {
	d := v.Dispatch
	if err := lockResources(ctx, tx, v.group, v.Target.ExecutorID, d.ResourcePoolIDs); err != nil {
		return err
	}
	for _, h := range v.holds {
		if h.Amount == 0 {
			continue
		}
		if err := requireRelease(tx.ExecContext(ctx, `UPDATE scheduler.resource_pools
    SET reserved=reserved-$2,updated_at=clock_timestamp() WHERE id=$1 AND reserved>=$2
    AND (window_started_at IS NOT DISTINCT FROM $3::timestamptz OR window_started_at>$3)`, h.ID, h.Amount, h.Window)); err != nil {
			return err
		}
	}
	if err := requireRelease(tx.ExecContext(ctx, `UPDATE scheduler.scheduling_groups
  SET fairness_reserved_usage=fairness_reserved_usage-$2,updated_at=clock_timestamp()
  WHERE id=$1 AND fairness_reserved_usage>=$2`, v.group, v.duration)); err != nil {
		return err
	}
	if err := requireRelease(tx.ExecContext(ctx, `UPDATE scheduler.task_attempts SET status='failed',error_code='DISPATCH_REJECTED',
  finished_at=clock_timestamp(),settled_at=clock_timestamp() WHERE id=$1 AND settled_at IS NULL`, d.AttemptID)); err != nil {
		return err
	}
	return requireRelease(tx.ExecContext(ctx, `UPDATE scheduler.tasks SET status='queued',updated_at=clock_timestamp()
  WHERE id=$1 AND status='leased'`, d.TaskID))
}
