package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

type dispatchRecord struct {
	scheduler.Delivery
	pushState        api.PushState
	settled, resumed bool
	group            string
	duration         int64
	holds            []poolHold
}

func (c *Core) Lookup(ctx context.Context, id string) (*scheduler.Delivery, error) {
	var d scheduler.Delivery
	var deadline sql.NullTime
	var lease, dispatch, attempt string
	var payload []byte
	err := c.db.QueryRowContext(ctx, `SELECT id,task_type,payload,expires_at,dispatch_id::text,attempt_id::text,lease_id::text,lease_expires_at FROM scheduler.tasks WHERE dispatch_id=$1`, id).Scan(&d.Dispatch.TaskID, &d.Dispatch.TaskType, &payload, &d.Dispatch.Deadline, &dispatch, &attempt, &lease, &deadline)
	if err != nil {
		return nil, err
	}
	if deadline.Valid {
		d.Dispatch.Deadline = &deadline.Time
	}
	d.Dispatch.Payload = json.RawMessage(payload)
	d.Dispatch.DispatchID = dispatch
	d.Dispatch.AttemptID = attempt
	d.Dispatch.LeaseID = lease
	return &d, nil
}
func requireRelease(res sql.Result, err error) error {
	if err != nil {
		return err
	}
	n, e := res.RowsAffected()
	if e != nil {
		return e
	}
	if n != 1 {
		return errors.New("dispatch reservation mismatch")
	}
	return nil
}
