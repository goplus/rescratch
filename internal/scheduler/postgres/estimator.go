package postgres

import (
	"context"
	"database/sql"
	"maps"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
)

const durationMetric = "estimated_duration_ms"

// 任务修正从 1 开始。节点压力的首个样本直接作为初始值。
func sample(ctx context.Context, tx *sql.Tx, scope, id, metric string, value, alpha float64) error {
	_, err := tx.ExecContext(ctx, `INSERT INTO scheduler.estimator_states AS s
    (scope_type,scope_id,metric,estimate,alpha,sample_count,model_version)
    VALUES($1,$2,$3,CASE WHEN $1='executor' THEN $4::float8 ELSE 1-$5::float8+$5*$4 END,$5,1,'v1')
    ON CONFLICT(scope_type,scope_id,metric,model_version) DO UPDATE SET
    estimate=(1-excluded.alpha)*s.estimate+excluded.alpha*$4,
    sample_count=s.sample_count+1, alpha=excluded.alpha,updated_at=clock_timestamp()`,
		scope, id, metric, value, alpha)
	return err
}

// 只从成功执行的完整读数学习。分母始终取提交值，不能再次校准派发估计。
func calibrate(ctx context.Context, tx *sql.Tx, s scheduler.SchedulerState, spec api.TaskSpec, r api.ExecutionReport) error {
	update := func(metric string, measured, original int64) error {
		if original <= 0 {
			return nil
		}
		ratio := float64(measured) / float64(original)
		return sample(ctx, tx, "task_type", spec.TaskType, metric, min(s.RatioMax, max(s.RatioMin, ratio)), s.EstimatorAlpha)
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

var loadMetrics = [4]string{"cpu_ratio", "memory_ratio", "rx_ratio", "tx_ratio"}

func sampleLoad(ctx context.Context, tx *sql.Tx, h api.ExecutorSnapshot, alpha float64) error {
	c, u := h.Capacity, h.Used
	// 不完整的快照只用于观测，避免缺测稀释之前的负载。
	if !c.Complete() || !u.Complete() {
		return nil
	}
	ratios := [4]float64{
		float64(*u.CPUMillis) / float64(*c.CPUMillis),
		float64(*u.MemoryBytes) / float64(*c.MemoryBytes),
		float64(*u.RxBytesPerSec) / float64(*c.RxBytesPerSec),
		float64(*u.TxBytesPerSec) / float64(*c.TxBytesPerSec),
	}
	for i, ratio := range ratios {
		if err := sample(ctx, tx, "executor", h.ExecutorID, loadMetrics[i], min(1, ratio), alpha); err != nil {
			return err
		}
	}
	return nil
}

func readLoads(ctx context.Context, tx *sql.Tx) (map[string]*[4]float64, error) {
	loads := make(map[string]*[4]float64)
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
					loads[id] = new([4]float64)
				}
				loads[id][i] = value
			}
		}
		return nil
	})
	return loads, err
}
