package postgres

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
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
	samples    []d.Observation // 最近两份成功采样
}

type dailyReference struct {
	day    time.Time      // 截止到该日 UTC 零点
	values d.Distribution // 各指标的有序样本，发布后不再修改
}

func (s *Store) reference(ctx context.Context, day time.Time) (d.Distribution, error) {
	if cache := s.referenceDay.Load(); cache != nil && cache.day.Equal(day) {
		return cache.values, nil
	}
	var dist d.Distribution
	rows, err := s.DB.QueryContext(ctx, `SELECT DISTINCT ON (entry.key,n) n,(entry.value->'Growth'->>n)::float8
 FROM discovery.inbox i CROSS JOIN LATERAL jsonb_each(i.facts->'heat') entry
 CROSS JOIN generate_series(0,2) n
 WHERE i.facts ? 'heat' AND i.processed_at<$1 AND i.processed_at>=$2 AND NOT i.conflicting
 AND (entry.value->'Samples'->-1->>'observedAt')::timestamptz >= $2
 AND (entry.value->'Samples'->-1->>'observedAt')::timestamptz < $1
 AND entry.value->'Growth'->>n IS NOT NULL
 ORDER BY entry.key,n,(entry.value->'Samples'->-1->>'observedAt')::timestamptz DESC,i.event_id`, day, day.AddDate(0, 0, -30))
	if err != nil {
		return dist, err
	}
	defer rows.Close()
	for rows.Next() {
		var i int
		var rate float64
		if err = rows.Scan(&i, &rate); err != nil {
			return dist, err
		}
		dist[i] = append(dist[i], rate)
	}
	for _, values := range dist {
		slices.Sort(values)
	}
	if err = rows.Err(); err != nil {
		return dist, err
	}
	s.referenceDay.Store(&dailyReference{
		day:    day,
		values: dist,
	})
	return dist, nil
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
		dist, err := s.reference(ctx, day)
		if err != nil {
			return plan, err
		}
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
					return plan, err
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
			plan.decisions[id] = d.Grade(samples, item.SharedAt, p.level, p.source, dist)
		}
	}
	return plan, nil
}

func (p heatPlan) apply(ctx context.Context, tx *sql.Tx, item d.MetadataResult) error {
	h, ok := p.decisions[item.ProjectID]
	if !ok {
		return nil
	}
	prev := p.prior[item.ProjectID]
	source, err := json.Marshal(h.Source)
	if err != nil {
		return err
	}
	result, err := tx.ExecContext(ctx, `UPDATE discovery.targets SET status=CASE WHEN $2::smallint=0 THEN 'ungraded' ELSE 'active' END,
 heat=nullif($2,0),heat_updated_at=$3,heat_source=$4,next_check_at=$5,retry_round=0,recovery_ref=NULL
 WHERE project_id=$1 AND task_type='scratch.project.metadata.v1' AND generation=$6 AND heat_updated_at IS NOT DISTINCT FROM $7 AND last_success_at=$3`,
		item.ProjectID, h.Level, item.ObservedAt, string(source), h.Next, prev.generation, prev.updated)
	if err != nil {
		return err
	}
	if n, _ := result.RowsAffected(); n != 1 {
		return fmt.Errorf("grade changed for project %d: %w", item.ProjectID, d.ErrStaleCandidate)
	}
	return nil
}
