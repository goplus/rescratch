package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

// ClaimPlans 重发未决提交时沿用原键和时间，新的独立轮次才分配序号。
func (s *Store) ClaimPlans(ctx context.Context, mode string, now time.Time, limit int) ([]d.PlanItem, error) {
	rows, err := s.DB.QueryContext(ctx, `WITH chosen AS MATERIALIZED (
 SELECT project_id,CASE WHEN phase='submitting' THEN generation ELSE nextval(pg_get_serial_sequence('discovery.project_state','generation')) END gen
 FROM discovery.project_state WHERE mode=$1 AND
 ((phase IN ('waiting','retry') AND next_check_at<=$2) OR (phase='submitting' AND retry_at<=$2))
 ORDER BY next_check_at,project_id LIMIT $3 FOR UPDATE SKIP LOCKED)
 UPDATE discovery.project_state p SET phase='submitting',retry_at=$2::timestamptz+interval '1 minute',
 generation=c.gen,work_key='scratch/plan/'||p.project_id||'/'||c.gen,task_id=NULL
 FROM chosen c WHERE c.project_id=p.project_id RETURNING p.project_id,p.mode,p.work_key,p.next_check_at`, mode, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []d.PlanItem
	for rows.Next() {
		var v d.PlanItem
		if err = rows.Scan(&v.ID, &v.Mode, &v.Key, &v.EligibleAt); err != nil {
			return nil, err
		}
		out = append(out, v)
	}
	return out, rows.Err()
}

func (s *Store) BindPlans(ctx context.Context, items []d.ScanReply, retry time.Time) error {
	keys, tasks, phases := []string{}, []string{}, []string{}
	for _, r := range items {
		phase := "accepted"
		if r.Status == "rejected" {
			phase = "review"
			if r.Code == "QUEUE_FULL" || r.Code == "IN_FLIGHT" {
				phase = "submitting"
			}
		}
		keys = append(keys, string(r.Key))
		tasks = append(tasks, string(r.Task))
		phases = append(phases, phase)
	}
	_, err := s.DB.ExecContext(ctx, `UPDATE discovery.project_state p SET phase=b.phase,task_id=NULLIF(b.task,''),retry_at=CASE WHEN b.phase='accepted' THEN $4::timestamptz+interval '1 hour' ELSE $4 END
 FROM unnest($1::text[],$2::text[],$3::text[]) b(key,task,phase)
 WHERE p.work_key=b.key AND p.phase='submitting'`, pq.Array(keys), pq.Array(tasks), pq.Array(phases), retry)
	return err
}

type planState struct {
	key         d.WorkKey
	task        d.TaskID
	phase, mode string
	level       int
}

func lockPlans(ctx context.Context, tx *sql.Tx, ids []int64) (map[d.ProjectID]planState, error) {
	rows, err := tx.QueryContext(ctx, `SELECT project_id,coalesce(work_key,''),coalesce(task_id,''),phase,mode,coalesce(interval_level,0)
 FROM discovery.project_state WHERE project_id=ANY($1) ORDER BY project_id FOR UPDATE`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	states := map[d.ProjectID]planState{}
	for rows.Next() {
		var v planState
		var id d.ProjectID
		if err = rows.Scan(&id, &v.key, &v.task, &v.phase, &v.mode, &v.level); err != nil {
			return nil, err
		}
		states[id] = v
	}
	return states, rows.Err()
}

type checkpoint struct {
	low, high, next d.ProjectID
	round           int64
}

func (c checkpoint) covers(round int64, id d.ProjectID) bool {
	return round > 0 && id >= c.low && id <= c.high && (round < c.round || round == c.round && id > c.next)
}

func loadCoverage(ctx context.Context, tx *sql.Tx, ids []int64) (map[d.RangeID]checkpoint, error) {
	rows, err := tx.QueryContext(ctx, `SELECT range_id,low_id,high_id,next_id,scan_round FROM discovery.scan_ranges WHERE range_id=ANY($1)`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[d.RangeID]checkpoint{}
	for rows.Next() {
		var id d.RangeID
		var v checkpoint
		if err = rows.Scan(&id, &v.low, &v.high, &v.next, &v.round); err != nil {
			return nil, err
		}
		out[id] = v
	}
	return out, rows.Err()
}

type planChange struct {
	ID     d.ProjectID
	Key    d.WorkKey
	Task   d.TaskID
	Mode   string
	Level  int
	Next   time.Time
	Action string
}

// ApplyTerminals 先按作品锁定独立计划，再批量写入处置动作。未被检查点覆盖的结果留给 Core 重投。
func (s *Store) ApplyTerminals(ctx context.Context, items []d.Terminal, policy d.RevisitPolicy, now time.Time) ([]string, error) {
	if len(items) == 0 {
		return nil, nil
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	var ids, ranges []int64
	for _, v := range items {
		ids = append(ids, int64(v.ID))
		if r, _, ok := v.ScanIdentity(); ok {
			ranges = append(ranges, int64(r))
		}
	}
	coverage, err := loadCoverage(ctx, tx, ranges)
	if err != nil {
		return nil, err
	}
	plans, err := lockPlans(ctx, tx, ids)
	if err != nil {
		return nil, err
	}
	var ack []string
	var changes []planChange
	seen := map[d.ProjectID]bool{}
	for _, v := range items {
		if seen[v.ID] {
			continue
		}
		seen[v.ID] = true
		old, exists := plans[v.ID]
		if exists {
			if old.key != v.Key || old.mode != v.Mode || old.task != "" && old.task != v.Task {
				continue
			}
			if old.phase == "ack_pending" {
				ack = append(ack, string(v.Task))
				continue
			}
			if old.phase != "accepted" && old.phase != "submitting" {
				continue
			}
		} else {
			r, round, ok := v.ScanIdentity()
			c := coverage[r]
			if !ok || !c.covers(round, v.ID) {
				continue
			}
		}
		action, err := policy.Decide(v, old.level)
		if err != nil {
			continue
		}
		ack = append(ack, string(v.Task))
		if !exists && action.Action == "delete" {
			continue
		}
		changes = append(changes, planChange{v.ID, v.Key, v.Task, v.Mode, action.Level, action.Next, action.Action})
	}
	if len(changes) > 0 {
		data, err := json.Marshal(changes)
		if err != nil {
			return nil, err
		}
		res, err := tx.ExecContext(ctx, `INSERT INTO discovery.project_state AS p(project_id,work_key,task_id,mode,phase,interval_level,next_check_at,after_ack,retry_at)
 SELECT "ID","Key","Task","Mode",'ack_pending',nullif("Level",0),"Next","Action",$2 FROM jsonb_to_recordset($1)
 AS j("ID" bigint,"Key" text,"Task" text,"Mode" text,"Level" int,"Next" timestamptz,"Action" text) ORDER BY "ID"
 ON CONFLICT(project_id) DO UPDATE SET task_id=excluded.task_id,phase='ack_pending',
 interval_level=excluded.interval_level,next_check_at=excluded.next_check_at,after_ack=excluded.after_ack,retry_at=excluded.retry_at
 WHERE p.work_key=excluded.work_key AND p.phase IN ('accepted','submitting')`, data, now)
		if err != nil {
			return nil, err
		}
		if n, err := res.RowsAffected(); err != nil || n != int64(len(changes)) {
			return nil, d.ErrStaleCandidate
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	return ack, nil
}

func (s *Store) PendingAcks(ctx context.Context, now time.Time, limit int) ([]string, error) {
	var ids pq.StringArray
	err := s.DB.QueryRowContext(ctx, `WITH due AS (SELECT project_id FROM discovery.project_state WHERE phase='ack_pending' AND retry_at<=$1
 ORDER BY retry_at,project_id LIMIT $2 FOR UPDATE SKIP LOCKED),
 claimed AS (UPDATE discovery.project_state p SET retry_at=$1::timestamptz+interval '30 seconds'
 FROM due WHERE p.project_id=due.project_id RETURNING p.task_id)
 SELECT ARRAY(SELECT task_id FROM claimed)`, now, limit).Scan(&ids)
	return ids, err
}

func (s *Store) FinishAcks(ctx context.Context, ids []string) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := s.DB.ExecContext(ctx, `WITH gone AS (
 DELETE FROM discovery.project_state WHERE phase='ack_pending' AND after_ack='delete' AND task_id=ANY($1))
 UPDATE discovery.project_state SET phase=after_ack,mode=CASE WHEN after_ack='waiting' THEN 'refresh' ELSE mode END,
 retry_at=NULL,after_ack=NULL WHERE phase='ack_pending' AND after_ack<>'delete' AND task_id=ANY($1)`, pq.Array(ids))
	return err
}

// StalePlan 只用于低频补查。轮询无结果时一次领取一个，避免挤占批量消费。
func (s *Store) StalePlan(ctx context.Context, now time.Time) (*d.Terminal, error) {
	var v d.Terminal
	err := s.DB.QueryRowContext(ctx, `WITH due AS (
 SELECT project_id FROM discovery.project_state WHERE phase='accepted' AND retry_at<=$1
 ORDER BY retry_at,project_id LIMIT 1 FOR UPDATE SKIP LOCKED)
 UPDATE discovery.project_state p SET retry_at=$1::timestamptz+interval '10 minutes'
 FROM due WHERE p.project_id=due.project_id RETURNING p.project_id,p.mode,p.work_key,p.task_id`, now).Scan(&v.ID, &v.Mode, &v.Key, &v.Task)
	if err == sql.ErrNoRows {
		return nil, nil
	}
	return &v, err
}
