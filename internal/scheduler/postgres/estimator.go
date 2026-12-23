package postgres

import (
	"context"
	"database/sql"
	"maps"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

const durationMetric = "estimated_duration_ms"

// 完整任务的资源和耗时修正系数从 1 开始。
func sampleTask(ctx context.Context, tx *sql.Tx, id, metric string, value, alpha float64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO scheduler.estimator_states AS s
    (scope_type,scope_id,metric,estimate,alpha,sample_count,model_version)
    VALUES('task_type',$1,$2,1-$4::float8+$4*$3::float8,$4,1,'v1')
    ON CONFLICT(scope_type,scope_id,metric,model_version) DO UPDATE SET
    estimate=(1-excluded.alpha)*s.estimate+excluded.alpha*$3,
    sample_count=s.sample_count+1, alpha=excluded.alpha,updated_at=clock_timestamp()`,
		id, metric, value, alpha)
	return err
}

// 只从成功执行的完整读数学习。分母始终取提交值，不能再次校准派发估计。
func calibrate(ctx context.Context, tx *sql.Tx, s scheduler.SchedulerState, spec api.TaskSpec, r api.ExecutionReport) error {
	update := func(metric string, measured, original int64) error {
		if original <= 0 {
			return nil
		}
		ratio := float64(measured) / float64(original)
		return sampleTask(ctx, tx, spec.TaskType, metric, min(s.RatioMax, max(s.RatioMin, ratio)), s.EstimatorAlpha)
	}
	if spec.EstimatedDurationMS != nil && r.DurationMS != nil {
		if err := update(durationMetric, *r.DurationMS, *spec.EstimatedDurationMS); err != nil {
			return err
		}
	}
	for k, v := range r.ActualUsage {
		if err := update(k, v, spec.EstimatedUsage[k]); err != nil {
			return err
		}
	}
	return nil
}

func readForecasts(ctx context.Context, tx *sql.Tx, old map[string]scheduler.Forecast) (map[string]scheduler.Forecast, []string, error) {
	next := make(map[string]scheduler.Forecast)
	err := each(ctx, tx, `SELECT scope_id,metric,estimate FROM scheduler.estimator_states
    WHERE scope_type='task_type' AND model_version='v1'`, func(row scanner) error {
		var id, metric string
		var value float64
		if err := row.Scan(&id, &metric, &value); err != nil {
			return err
		}
		f := next[id]
		if metric == durationMetric {
			f.DurationFactor = value
		} else {
			if f.UsageFactors == nil {
				f.UsageFactors = map[string]float64{}
			}
			f.UsageFactors[metric] = value
		}
		next[id] = f
		return nil
	})
	var changed []string
	for id, f := range next {
		prev := old[id]
		if f.DurationFactor != prev.DurationFactor || !maps.Equal(f.UsageFactors, prev.UsageFactors) {
			changed = append(changed, id)
		}
	}
	for id := range old {
		if _, ok := next[id]; !ok {
			changed = append(changed, id)
		}
	}
	return next, changed, err
}

var loadMetrics = [scheduler.PhysicalMetrics]string{"cpu_ratio", "memory_ratio", "rx_ratio", "tx_ratio"}

func sampleLoad(ctx context.Context, tx *sql.Tx, h api.ExecutorSnapshot, alpha float64) error {
	c, u := h.Capacity, h.Used
	// 不完整的快照只用于观测，避免缺测稀释之前的负载。
	if !c.Complete() || !u.Complete() {
		return nil
	}
	ratios := [scheduler.PhysicalMetrics]float64{
		float64(*u.CPUMillis) / float64(*c.CPUMillis),
		float64(*u.MemoryBytes) / float64(*c.MemoryBytes),
		float64(*u.RxBytesPerSec) / float64(*c.RxBytesPerSec),
		float64(*u.TxBytesPerSec) / float64(*c.TxBytesPerSec),
	}
	for i, ratio := range ratios {
		ratios[i] = min(1, ratio)
	}
	_, err := tx.ExecContext(ctx, `INSERT INTO scheduler.estimator_states AS s
    (scope_type,scope_id,metric,estimate,alpha,sample_count,model_version)
    SELECT 'executor',$1,metric,ratio,$2,1,'v1' FROM unnest($3::text[],$4::float8[]) AS r(metric,ratio)
    ON CONFLICT(scope_type,scope_id,metric,model_version) DO UPDATE SET
    estimate=(1-excluded.alpha)*s.estimate+excluded.alpha*excluded.estimate,
    sample_count=s.sample_count+1,alpha=excluded.alpha,updated_at=clock_timestamp()`,
		h.ExecutorID, alpha, pq.Array(loadMetrics[:]), pq.Array(ratios[:]))
	return err
}

func readLoads(ctx context.Context, tx *sql.Tx) (map[string]*[scheduler.PhysicalMetrics]float64, error) {
	loads := make(map[string]*[scheduler.PhysicalMetrics]float64)
	err := each(ctx, tx, `SELECT scope_id,metric,estimate FROM scheduler.estimator_states
    WHERE scope_type='executor' AND model_version='v1'`, func(row scanner) error {
		var id, metric string
		var value float64
		if err := row.Scan(&id, &metric, &value); err != nil {
			return err
		}
		for i, name := range loadMetrics {
			if name == metric {
				if loads[id] == nil {
					loads[id] = new([scheduler.PhysicalMetrics]float64)
				}
				loads[id][i] = value
			}
		}
		return nil
	})
	return loads, err
}
