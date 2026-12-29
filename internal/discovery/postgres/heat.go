package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"

	"slices"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

type MetricsReader interface {
	ReadMetrics(context.Context, []d.ProjectID, time.Time, time.Time) (map[d.ProjectID][]d.Observation, error)
}

type priorGrade struct {
	generation d.Generation    // 计算前读取的目标代次
	updated    *time.Time      // 前一份快照的采样时间
	level      d.Heat          // 缺少分级时为 0
	source     d.HeatSource    // 连续观察状态
	samples    []d.Observation // 最近至多三份成功采样
}

func (s *Store) priorGrades(ctx context.Context, ids []int64) (map[d.ProjectID]priorGrade, error) {
	out := map[d.ProjectID]priorGrade{}
	rows, err := s.DB.QueryContext(ctx, `SELECT t.project_id,t.generation,t.heat_updated_at,coalesce(t.heat,0),t.heat_source,
 (SELECT i.facts->'heat'->(t.project_id::text)->'Samples' FROM discovery.inbox i
 WHERE (i.facts->'heat') ? t.project_id::text AND i.processed_at IS NOT NULL
 ORDER BY i.processed_at DESC,i.event_id DESC LIMIT 1)
 FROM discovery.targets t WHERE t.task_type='scratch.project.metadata.v1' AND t.project_id=ANY($1)`, pq.Array(ids))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var id d.ProjectID
		var p priorGrade
		var src, samples []byte
		if err = rows.Scan(&id, &p.generation, &p.updated, &p.level, &src, &samples); err != nil {
			return nil, err
		}
		if src != nil {
			if err = json.Unmarshal(src, &p.source); err != nil {
				return nil, err
			}
		}
		if samples != nil {
			if err = json.Unmarshal(samples, &p.samples); err != nil {
				return nil, err
			}
		}
		out[id] = p
	}
	return out, rows.Err()
}

type heatPlan struct {
	prior     map[d.ProjectID]priorGrade     // 写入前校验的目标状态
	decisions map[d.ProjectID]d.HeatDecision // 随本次回执保存的分级依据
}

func (s *Store) planHeat(ctx context.Context, items []d.MetadataResult, tracking bool) (heatPlan, error) {
	var ids []int64
	plan := heatPlan{decisions: map[d.ProjectID]d.HeatDecision{}}
	for _, item := range items {
		if item.Snapshot != nil && (item.Outcome == d.OutcomeSaved || item.Outcome == d.OutcomeUnchanged) {
			ids = append(ids, int64(item.ProjectID))
		}
	}
	if len(ids) == 0 {
		return plan, nil
	}
	var err error
	plan.prior, err = s.priorGrades(ctx, ids)
	if err != nil {
		return plan, err
	}
	days := map[time.Time][]d.ProjectID{}
	current := map[d.ProjectID]d.MetadataResult{}
	for _, item := range items {
		if item.Snapshot == nil || item.Outcome != d.OutcomeSaved && item.Outcome != d.OutcomeUnchanged {
			continue
		}
		p, exists := plan.prior[item.ProjectID]
		if !tracking && !exists || p.updated != nil && !item.ObservedAt.After(*p.updated) {
			continue
		}
		day := item.ObservedAt.UTC().Truncate(24 * time.Hour)
		days[day] = append(days[day], item.ProjectID)
		current[item.ProjectID] = item
	}
	for day, projects := range days {
		var needed []threshold
		var missing []d.ProjectID
		for _, id := range projects {
			if len(plan.prior[id].samples) < 2 {
				missing = append(missing, id)
			}
		}
		if s.History != nil {
			for batch := range slices.Chunk(missing, 100) {
				end := day.AddDate(0, 0, 1)
				history, err := s.History.ReadMetrics(ctx, batch, end.AddDate(0, 0, -90), end)
				if err != nil {
					if ctx.Err() != nil {
						return plan, ctx.Err()
					}
					// 只使用已完整读完的作品，其余依赖本地快照。
					var partial interface {
						CompleteMetrics() map[d.ProjectID][]d.Observation
					}
					if !errors.As(err, &partial) {
						continue
					}
					history = partial.CompleteMetrics()
				}
				for _, id := range batch {
					p := plan.prior[id]
					p.samples = append(history[id], p.samples...)
					plan.prior[id] = p
				}
			}
		}
		for _, id := range projects {
			p := plan.prior[id]
			item := current[id]
			slices.SortStableFunc(p.samples, func(a, b d.Observation) int { return a.ObservedAt.Compare(b.ObservedAt) })
			var samples []d.Observation
			for _, v := range p.samples {
				if !v.ObservedAt.Before(item.Snapshot.ObservedAt) {
					continue
				}
				if n := len(samples); n > 0 && samples[n-1].ObservedAt.Equal(v.ObservedAt) {
					samples[n-1] = v
				} else {
					samples = append(samples, v)
				}
			}
			samples = append(samples, *item.Snapshot)
			p.samples = samples
			plan.prior[id] = p
			if n := len(samples); n >= 2 {
				for metric, v := range d.Growth(samples[n-2], samples[n-1]) {
					if v != nil {
						needed = append(needed, threshold{metric, *v})
					}
				}
			}
		}
		ref, err := s.reference(ctx, day, needed)
		if err != nil {
			return plan, err
		}
		for _, id := range projects {
			p := plan.prior[id]
			plan.decisions[id] = d.Grade(p.samples, current[id].SharedAt, p.level, p.source, ref)
		}
	}
	return plan, nil
}

// writeTargets 仅给实际更新的目标写入分级，延迟回执不能覆盖新快照。
func (p heatPlan) writeTargets(ctx context.Context, tx *sql.Tx, items []d.MetadataResult, track []d.TaskType, now time.Time, existingOnly, refresh bool) (map[d.ProjectID]bool, error) {
	type target struct {
		ID                d.ProjectID
		Status            d.TargetStatus
		Observed, Applied *d.ObservationRef
		At, Success       *time.Time
		Recovery          *d.RecoveryRef
	}
	tracking := slices.Contains(track, d.TaskMetadata)
	var batch []target
	for _, item := range items {
		if !tracking && !existingOnly {
			break
		}
		if item.Outcome != d.OutcomeSaved && item.Outcome != d.OutcomeUnchanged && item.Outcome != d.OutcomeSaveFailed {
			continue
		}
		t := target{ID: item.ProjectID, Status: d.TargetUngraded, Observed: item.ObservationRef, At: item.ObservedAt, Recovery: item.RecoveryRef}
		if item.Outcome == d.OutcomeSaveFailed {
			t.Status = d.TargetBlocked
		} else if item.Snapshot != nil {
			t.Applied, t.Success = item.ObservationRef, item.ObservedAt
		}
		batch = append(batch, t)
	}
	written := map[d.ProjectID]bool{}
	if len(batch) > 0 {
		raw, err := json.Marshal(batch)
		if err != nil {
			return nil, err
		}
		rows, err := tx.QueryContext(ctx, `INSERT INTO discovery.targets AS t(project_id,task_type,item_key,status,observed_ref,applied_ref,last_observed_at,last_success_at,recovery_ref,next_check_at)
 SELECT "ID",'scratch.project.metadata.v1','',"Status","Observed","Applied","At","Success","Recovery",CASE WHEN "Status"<>'blocked' THEN "At" END
 FROM jsonb_to_recordset($1) AS x("ID" bigint,"Status" text,"Observed" text,"Applied" text,"At" timestamptz,"Success" timestamptz,"Recovery" text)
 WHERE $2 OR EXISTS(SELECT FROM discovery.targets WHERE project_id=x."ID" AND task_type='scratch.project.metadata.v1' AND item_key='')
 ON CONFLICT(project_id,task_type,item_key) DO UPDATE SET status=excluded.status,observed_ref=excluded.observed_ref,
 applied_ref=coalesce(excluded.applied_ref,t.applied_ref),last_observed_at=excluded.last_observed_at,
 last_success_at=coalesce(excluded.last_success_at,t.last_success_at),recovery_ref=excluded.recovery_ref,
 next_check_at=excluded.next_check_at,retry_round=0
 WHERE (t.last_observed_at IS NULL OR t.last_observed_at<=excluded.last_observed_at)
 AND (t.heat_updated_at IS NULL OR t.heat_updated_at<excluded.last_observed_at) RETURNING project_id`, string(raw), tracking)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		for rows.Next() {
			var id d.ProjectID
			if err := rows.Scan(&id); err != nil {
				return nil, err
			}
			written[id] = true
		}
		if err := rows.Err(); err != nil {
			return nil, err
		}
	}
	type grade struct {
		ID       d.ProjectID
		Level    d.Heat
		Source   d.HeatSource
		Next     time.Time
		Gen      d.Generation
		Previous *time.Time
		At       time.Time
	}
	var grades []grade
	for id, h := range p.decisions {
		if !written[id] {
			delete(p.decisions, id)
			continue
		}
		prev := p.prior[id]
		grades = append(grades, grade{id, h.Level, h.Source, h.Next, prev.generation, prev.updated, h.Samples[len(h.Samples)-1].ObservedAt})
	}
	if len(grades) > 0 {
		raw, err := json.Marshal(grades)
		if err != nil {
			return nil, err
		}
		result, err := tx.ExecContext(ctx, `UPDATE discovery.targets t SET status=CASE WHEN "Level"=0 THEN 'ungraded' ELSE 'active' END,
 heat=nullif("Level",0),heat_updated_at="At",heat_source="Source",next_check_at="Next",retry_round=0,recovery_ref=NULL
 FROM jsonb_to_recordset($1) AS x("ID" bigint,"Level" smallint,"Source" jsonb,"Next" timestamptz,"Gen" bigint,"Previous" timestamptz,"At" timestamptz)
 WHERE t.project_id="ID" AND t.task_type='scratch.project.metadata.v1' AND t.generation="Gen"
 AND t.heat_updated_at IS NOT DISTINCT FROM "Previous" AND t.last_success_at="At"`, string(raw))
		if err != nil {
			return nil, err
		}
		n, err := result.RowsAffected()
		if err != nil {
			return nil, err
		}
		if n != int64(len(grades)) {
			return nil, d.ErrStaleCandidate
		}
	}
	if !slices.Contains(track, d.TaskArchive) && !slices.Contains(track, d.TaskComments) {
		return written, nil
	}
	type observation struct {
		ID           d.ProjectID
		Ref          *d.ObservationRef
		At, Modified *time.Time
		Avatar       *d.AvatarPayload `json:",omitempty"`
	}
	var observed []observation
	for _, item := range items {
		if (item.Outcome == d.OutcomeSaved || item.Outcome == d.OutcomeUnchanged) && (!refresh || written[item.ProjectID]) {
			observed = append(observed, observation{item.ProjectID, item.ObservationRef, item.ObservedAt, item.ModifiedAt, item.Avatar})
		}
	}
	if len(observed) == 0 {
		return written, nil
	}
	data, err := json.Marshal(observed)
	if err != nil {
		return nil, err
	}
	if slices.Contains(track, d.TaskArchive) {
		_, err = tx.ExecContext(ctx, `INSERT INTO discovery.targets AS t(project_id,task_type,item_key,status,last_observed_at,checkpoint,next_check_at,observed_modified_at)
 SELECT "ID",$2,'check','active',"At",jsonb_build_object('Observation',"Ref"),$3,"Modified"
 FROM jsonb_to_recordset($1) AS x("ID" bigint,"Ref" text,"At" timestamptz,"Modified" timestamptz)
 ON CONFLICT(project_id,task_type,item_key) DO UPDATE SET
 observed_modified_at=excluded.observed_modified_at,last_observed_at=excluded.last_observed_at,checkpoint=excluded.checkpoint,status='active',next_check_at=excluded.next_check_at,retry_round=0,recovery_ref=NULL
 WHERE t.last_observed_at IS NULL OR (t.last_observed_at,t.checkpoint->>'Observation') < (excluded.last_observed_at,excluded.checkpoint->>'Observation')`, string(data), d.TaskArchive, now)
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(observed, func(o observation) bool { return o.Avatar != nil }) {
			_, err = tx.ExecContext(ctx, `INSERT INTO discovery.targets AS t(project_id,task_type,item_key,checkpoint,status,next_check_at,last_observed_at)
 SELECT DISTINCT ON ("Avatar"->>'UserID') "ID",$2,'avatar:'||("Avatar"->>'UserID'),jsonb_build_object('Avatar',"Avatar"),'active',$3,"At"
 FROM jsonb_to_recordset($1) AS x("ID" bigint,"Avatar" jsonb,"At" timestamptz)
 WHERE "Avatar" IS NOT NULL ORDER BY "Avatar"->>'UserID',"At" DESC,"ID"
 ON CONFLICT(item_key) WHERE item_key LIKE 'avatar:%' AND task_type='scratch.asset.collect.v2'
 DO UPDATE SET project_id=excluded.project_id,checkpoint=excluded.checkpoint,last_observed_at=excluded.last_observed_at,
 status=CASE WHEN t.next_check_at IS NULL THEN 'active' ELSE t.status END,
 next_check_at=coalesce(t.next_check_at,excluded.next_check_at),
 retry_round=CASE WHEN t.next_check_at IS NULL THEN 0 ELSE t.retry_round END
 WHERE (t.next_check_at IS NULL OR t.checkpoint->'Avatar' IS DISTINCT FROM excluded.checkpoint->'Avatar')
 AND excluded.last_observed_at>greatest(t.last_success_at,t.last_observed_at)
 AND NOT EXISTS(SELECT 1 FROM discovery.submissions s WHERE s.target_id=t.target_id AND s.applied_at IS NULL)`, string(data), d.TaskRepair, now)
			if err != nil {
				return nil, err
			}
		}
	}
	if slices.Contains(track, d.TaskComments) {
		_, err = tx.ExecContext(ctx, `INSERT INTO discovery.targets AS t(project_id,task_type,item_key,status,next_check_at)
 SELECT "ID",$2,'roots','active',$3 FROM jsonb_to_recordset($1) AS x("ID" bigint)
 ON CONFLICT(project_id,task_type,item_key) DO UPDATE SET next_check_at=excluded.next_check_at
 WHERE t.generation=0 AND t.next_check_at IS NULL AND t.status='active'`, string(data), d.TaskComments, now)
		if err != nil {
			return nil, err
		}
	}
	return written, nil
}
