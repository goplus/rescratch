package postgres

import (
	"context"
	"database/sql"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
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

func (b *settlement) flushSamples(context.Context, *sql.Tx) error { return nil }

func readForecasts(_ context.Context, _ *sql.Tx, old map[string]scheduler.Forecast) (map[string]scheduler.Forecast, []string, error) {
	return old, nil, nil
}
