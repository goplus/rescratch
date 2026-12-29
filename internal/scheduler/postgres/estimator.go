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

type sampleKey struct{ kind, metric string }
type correction struct {
	factor, offset float64
	count          int64
}

// 顺序合成 EWMA 的线性变换，保留逐条校准的样本顺序和次数，每批只写一次。
func (b *settlement) sample(spec api.TaskSpec, r api.ExecutionReport) {
	s := b.state
	update := func(metric string, measured, original int64) {
		if original <= 0 {
			return
		}
		k := sampleKey{spec.TaskType, metric}
		v := b.samples[k]
		if v.count == 0 {
			v.factor = 1
		}
		ratio := min(s.RatioMax, max(s.RatioMin, float64(measured)/float64(original)))
		v.factor *= 1 - s.EstimatorAlpha
		v.offset = (1-s.EstimatorAlpha)*v.offset + s.EstimatorAlpha*ratio
		v.count++
		b.samples[k] = v
	}
	if spec.EstimatedDurationMS != nil && r.DurationMS != nil {
		update(durationMetric, *r.DurationMS, *spec.EstimatedDurationMS)
	}
	for k, v := range r.ActualUsage {
		update(k, v, spec.EstimatedUsage[k])
	}
}

func (b *settlement) flushSamples(ctx context.Context, tx *sql.Tx) error {
	if len(b.samples) == 0 {
		return nil
	}
	var kinds, metrics []string
	var factors, offsets []float64
	var counts []int64
	for k, v := range b.samples {
		kinds = append(kinds, k.kind)
		metrics = append(metrics, k.metric)
		factors = append(factors, v.factor)
		offsets = append(offsets, v.offset)
		counts = append(counts, v.count)
	}
	_, err := tx.ExecContext(ctx, `WITH samples AS (
 SELECT * FROM unnest($1::text[],$2::text[],$3::float8[],$4::float8[],$5::bigint[]) AS x(kind,metric,factor,bias,n))
 INSERT INTO scheduler.estimator_states AS s(scope_type,scope_id,metric,estimate,alpha,sample_count,model_version)
 SELECT 'task_type',kind,metric,factor+bias,$6,n,'v1' FROM samples ORDER BY kind,metric
 ON CONFLICT(scope_type,scope_id,metric,model_version) DO UPDATE SET
 estimate=(SELECT factor*s.estimate+bias FROM samples WHERE kind=s.scope_id AND samples.metric=s.metric),
 sample_count=s.sample_count+excluded.sample_count,alpha=excluded.alpha,updated_at=clock_timestamp()`,
		pq.Array(kinds), pq.Array(metrics), pq.Array(factors), pq.Array(offsets), pq.Array(counts), b.state.EstimatorAlpha)
	return err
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
