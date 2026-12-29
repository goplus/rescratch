package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"slices"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

type attemptInput struct {
	Task      string             `json:"task"`
	Node      string             `json:"node"`
	Duration  int64              `json:"duration"`
	Effective api.ResourceVector `json:"effective"`
	Reserved  api.ResourceVector `json:"reserved"`
	Ref       reservation        `json:"ref"`
}

// 仅传递预留参数，不重复编码任务载荷。按任务编号关联 RETURNING，不能假设数据库按输入顺序返回。
func (c *Core) writeReservations(ctx context.Context, tx *sql.Tx, r scheduler.Round, picks []*scheduler.Choice, tasks map[string]scheduler.Task) ([]*scheduler.Delivery, []event, error) {
	nodes := map[string]scheduler.Executor{}
	for _, e := range r.Executors {
		nodes[e.ID] = e.Executor
	}
	groups := map[string]int64{}
	pools := map[string]int64{}
	var inputs []attemptInput
	var ds []*scheduler.Delivery
	byID := map[string]*api.Dispatch{}
	for _, ch := range picks {
		node := nodes[ch.ExecutorID]
		spec := tasks[ch.TaskID].Spec
		ref := reservation{Target: api.Target{ExecutorID: node.ID, SessionID: *node.SessionID, Endpoint: node.Endpoint}, Holds: c.holds(r, ch)}
		d := &scheduler.Delivery{Target: ref.Target, State: api.Unknown, Dispatch: api.Dispatch{
			TaskID: ch.TaskID, TaskType: ch.TaskType, Payload: spec.Payload, Deadline: spec.ExpiresAt, EffectiveUsage: ch.Effective.Usage,
			ReservedUsage: make(api.ResourceVector), ResourcePoolIDs: slices.Clone(c.policy.Types[ch.TaskType].ResourcePoolIDs),
		}}
		for _, h := range ref.Holds {
			p := r.Pools[h.ID]
			if p.Mode == "window" {
				d.Dispatch.ReservedUsage[p.Resource] = h.Amount
			}
			if p.Mode != "rate" {
				pools[h.ID] += h.Amount
			}
		}
		groups[ch.GroupID] += ch.Effective.DurationMS
		inputs = append(inputs, attemptInput{ch.TaskID, node.ID, ch.Effective.DurationMS, ch.Effective.Usage, d.Dispatch.ReservedUsage, ref})
		ds = append(ds, d)
		byID[ch.TaskID] = &d.Dispatch
	}
	raw, err := json.Marshal(inputs)
	if err != nil {
		return nil, nil, err
	}
	err = each(ctx, tx, `WITH eligible AS (
 UPDATE scheduler.tasks SET status='leased',retry_at=NULL,updated_at=clock_timestamp()
 WHERE id IN (SELECT task FROM jsonb_to_recordset($1::jsonb) AS x(task uuid))
 AND status='queued' AND eligible_at<=clock_timestamp() AND (retry_at IS NULL OR retry_at<=clock_timestamp())
 AND (expires_at IS NULL OR expires_at>clock_timestamp()) RETURNING id
 )
 INSERT INTO scheduler.task_attempts
 (task_id,attempt_no,executor_id,dispatch_id,lease_id,status,effective_usage,effective_duration_ms,
 reserved_usage,reservation_refs,lease_expires_at,checkpoint,checkpoint_version)
 SELECT x.task,COALESCE(a.attempt_no,0)+1,x.node,gen_random_uuid(),gen_random_uuid(),'created',x.effective,x.duration,
 x.reserved,x.ref,clock_timestamp()+$2*interval '1 microsecond',a.checkpoint,COALESCE(a.checkpoint_version,0)
 FROM jsonb_to_recordset($1::jsonb) AS x(task uuid,node text,duration bigint,effective jsonb,reserved jsonb,ref jsonb)
 JOIN eligible e ON e.id=x.task
 LEFT JOIN LATERAL (SELECT attempt_no,checkpoint,checkpoint_version FROM scheduler.task_attempts
 WHERE task_id=x.task ORDER BY attempt_no DESC LIMIT 1) a ON true
 RETURNING task_id,id,dispatch_id,lease_id,lease_expires_at,checkpoint,checkpoint_version`, func(row scanner) error {
		var d api.Dispatch
		if err := row.Scan(&d.TaskID, &d.AttemptID, &d.DispatchID, &d.LeaseID, &d.LeaseExpiresAt, (*[]byte)(&d.Checkpoint), &d.CheckpointVersion); err != nil {
			return err
		}
		out := byID[d.TaskID]
		out.AttemptID, out.DispatchID, out.LeaseID = d.AttemptID, d.DispatchID, d.LeaseID
		out.LeaseExpiresAt, out.Checkpoint, out.CheckpointVersion = d.LeaseExpiresAt, d.Checkpoint, d.CheckpointVersion
		delete(byID, d.TaskID)
		return nil
	}, string(raw), c.policy.LeaseTTL.Microseconds())
	if err != nil {
		return nil, nil, err
	}
	if len(byID) != 0 {
		return nil, nil, errors.New("task no longer eligible")
	}
	if err = applyHolds(ctx, tx, groups, pools, r, picks[len(picks)-1].NextState); err != nil {
		return nil, nil, err
	}
	var events []event
	for i, ch := range picks {
		d := ds[i].Dispatch
		events = append(events, event{task: ch.TaskID, attempt: d.AttemptID, executor: ch.ExecutorID, kind: "attempt_dispatched", status: api.TaskLeased,
			detail: map[string]any{"dispatch_id": d.DispatchID, "tier": ch.Tier, "jump": ch.Jump, "heartbeat_sequence": nodes[ch.ExecutorID].LatestSnapshot.Sequence, "load": ch.Load, "slot_ms": ch.Effective.DurationMS}})
	}
	return ds, events, nil
}

func applyHolds(ctx context.Context, tx *sql.Tx, groups, pools map[string]int64, r scheduler.Round, s scheduler.SchedulerState) error {
	for _, v := range []struct {
		amounts map[string]int64
		query   string
		window  bool
	}{
		{groups, `UPDATE scheduler.scheduling_groups g SET fairness_reserved_usage=g.fairness_reserved_usage+x.amount,updated_at=clock_timestamp()
 FROM unnest($1::text[],$2::bigint[]) x(id,amount) WHERE g.id=x.id`, false},
		{pools, `UPDATE scheduler.resource_pools p SET reserved=p.reserved+x.amount,
 window_started_at=CASE WHEN mode='window' THEN COALESCE(window_started_at,$3::timestamptz) END,
 window_ends_at=CASE WHEN mode='window' THEN COALESCE(window_ends_at,$3::timestamptz+window_ms*interval '1 millisecond') END,
 updated_at=clock_timestamp() FROM unnest($1::text[],$2::bigint[]) x(id,amount) WHERE p.id=x.id`, true},
	} {
		if len(v.amounts) == 0 {
			continue
		}
		var ids []string
		var amounts []int64
		for id, n := range v.amounts {
			ids = append(ids, id)
			amounts = append(amounts, n)
		}
		args := []any{pq.Array(ids), pq.Array(amounts)}
		if v.window {
			args = append(args, r.Now)
		}
		res, err := tx.ExecContext(ctx, v.query, args...)
		if err != nil {
			return err
		}
		if n, err := res.RowsAffected(); err != nil || int(n) != len(ids) {
			return errors.New("scheduler reservation mismatch")
		}
	}
	_, err := tx.ExecContext(ctx, `UPDATE scheduler.scheduler_state SET normal_dispatch_count=$1,emergency_credit=$2,
 updated_at=clock_timestamp() WHERE scope_id='default'`, s.NormalDispatchCount, s.EmergencyCredit)
	return err
}
