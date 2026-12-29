package postgres

import (
	"context"
	"encoding/json"
	"slices"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

// 外部历史和热度在锁外按段读取。只锁本段的目标、原单和回执；任一代次或证据变化时回退逐项核验。
func (s *Store) applySaved(ctx context.Context, events []d.InboxEvent, items []d.MetadataResult, track []d.TaskType, now time.Time) error {
	plan, err := s.planHeat(ctx, items, slices.Contains(track, d.TaskMetadata))
	if err != nil {
		return err
	}
	ids := make([]string, len(events))
	for i, event := range events {
		ids[i] = string(event.ID)
	}
	tx, err := s.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	rows, err := tx.QueryContext(ctx, `SELECT i.event_id,i.task_id,t.project_id,t.generation
 FROM discovery.inbox i JOIN discovery.submissions s USING(task_id)
 JOIN discovery.targets t USING(target_id)
 WHERE i.event_id=ANY($1) AND i.processed_at IS NULL AND NOT i.conflicting
 AND s.batch_key IS NOT NULL AND s.applied_at IS NULL AND s.generation=t.generation
 AND s.spec->>'group'='scratch-refresh' AND NOT (s.spec->'payload' ? 'recovery_ref')
 ORDER BY t.target_id FOR UPDATE OF t,s,i`, pq.Array(ids))
	if err != nil {
		return err
	}
	defer rows.Close()
	type identity struct {
		task       d.TaskID
		project    d.ProjectID
		generation d.Generation
	}
	locked := map[d.EventID]identity{}
	for rows.Next() {
		var id d.EventID
		var v identity
		if err = rows.Scan(&id, &v.task, &v.project, &v.generation); err != nil {
			return err
		}
		locked[id] = v
	}
	if err = rows.Err(); err != nil {
		return err
	}
	for i, event := range events {
		id := items[i].ProjectID
		if locked[event.ID] != (identity{event.TaskID, id, plan.prior[id].generation}) {
			return d.ErrStaleCandidate
		}
	}
	written, err := plan.writeTargets(ctx, tx, items, track, now, true, true)
	if err != nil {
		return err
	}
	type row struct {
		Event   d.EventID
		Task    d.TaskID
		Outcome d.Outcome
		Facts   factsJSON
		Sample  *d.ItemUsage
	}
	data := make([]row, len(items))
	for i, item := range items {
		event := events[i]
		facts := factsOut(event.Facts)
		facts.Items = []d.MetadataResult{item}
		facts.Follow = &followCounts{}
		id := item.ProjectID
		if grade, ok := plan.decisions[id]; ok {
			facts.Heat = map[d.ProjectID]d.HeatDecision{id: grade}
		}
		if written[id] && item.Changed != nil && plan.prior[id].updated != nil {
			facts.Follow.Total = 1
			if *item.Changed {
				facts.Follow.Positive = 1
			}
		}
		data[i] = row{event.ID, event.TaskID, item.Outcome, facts, event.Measured}
	}
	raw, err := json.Marshal(data)
	if err != nil {
		return err
	}
	res, err := tx.ExecContext(ctx, `WITH v AS MATERIALIZED (
  SELECT * FROM jsonb_to_recordset($1) x("Event" text,"Task" text,"Outcome" text,"Facts" jsonb,"Sample" jsonb)),
 settled AS (UPDATE discovery.submissions s SET outcome=v."Outcome",applied_at=$2
 FROM v WHERE s.task_id=v."Task" RETURNING s.task_id,s.estimate),
 samples AS (INSERT INTO discovery.usage_samples(task_id,group_name,execution_mode,objects,band,concurrency,occurred_at,applied_at,download_bytes,upload_bytes,worker_ms,duration_ms,succeeded)
 SELECT s.task_id,'scratch-refresh',$3,1,(s.estimate#>>'{inputs,Follow,Band}')::int,
 coalesce((s.estimate#>>'{inputs,Concurrency}')::bigint,0),$4,$2,
 ("Sample"#>>'{Usage,DownloadBytes}')::bigint,("Sample"#>>'{Usage,UploadBytes}')::bigint,
 ("Sample"#>>'{Usage,WorkerMS}')::bigint,("Sample"->>'Duration')::bigint,true
 FROM settled s JOIN v ON v."Task"=s.task_id WHERE "Sample" IS NOT NULL)
 UPDATE discovery.inbox i SET facts=v."Facts",processed_at=$2,result_at=$4,has_confirmed=true,all_resolved=true
 FROM v WHERE i.event_id=v."Event"`, string(raw), now, d.ExecutionFetch, events[0].Facts.OccurredAt)
	if err != nil {
		return err
	}
	if n, _ := res.RowsAffected(); n != int64(len(events)) {
		return d.ErrConflict
	}
	return tx.Commit()
}
