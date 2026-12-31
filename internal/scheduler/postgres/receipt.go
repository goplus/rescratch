package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

// dispatchRecord 只依赖派发时保存的引用，后续注册或类型配置变化不改变旧预留。
type dispatchRecord struct {
	scheduler.Delivery
	pushState api.PushState // 原始 Push 终态
	settled   bool          // 尝试是否已结算
	resumed   bool          // 本次派发是否从上次尝试的断点开始
	group     string        // 原计费组
	duration  int64         // 预留的执行位毫秒
	holds     []poolHold    // 按原池和窗口释放
}

const dispatchRows = `SELECT a.id,a.task_id,a.dispatch_id,a.lease_id,a.lease_expires_at,t.task_type,t.payload,t.expires_at,
 a.effective_usage,a.reserved_usage,a.reservation_refs,t.group_id,a.effective_duration_ms,a.status,a.error_code,coalesce(a.push_state,''),a.checkpoint,a.checkpoint_version,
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
		&effective, &reserved, &refs, &v.group, &v.duration, &state, &code, &v.pushState, (*[]byte)(&d.Checkpoint), &d.CheckpointVersion, &v.settled, &v.resumed)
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
