package collection

import (
	"context"
	"database/sql"
	"encoding/json"
	"sync"
	"time"

	"github.com/google/uuid"
)

type stageSample struct {
	Samples int64 `json:"samples"`
	TotalMs int64 `json:"totalMs"`
	MaxMs   int64 `json:"maxMs"`
}

type stageStats struct {
	mu            sync.Mutex
	delta         map[string]stageSample
	queued        time.Time
	queueDeadline time.Time
}

func (s *stageStats) add(key string, elapsed time.Duration) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.delta == nil {
		s.delta = make(map[string]stageSample)
	}
	sample := s.delta[key]
	ms := elapsed.Milliseconds()
	sample.Samples++
	sample.TotalMs += ms
	sample.MaxMs = max(sample.MaxMs, ms)
	s.delta[key] = sample
}

func (s *stageStats) finishQueue(at time.Time) {
	if s == nil || s.queued.IsZero() {
		return
	}
	if !s.queueDeadline.IsZero() && at.After(s.queueDeadline) {
		at = s.queueDeadline
	}
	s.add("waitQueue", max(0, at.Sub(s.queued)))
	s.queued = time.Time{}
}

func elapsedWithinBudget(ctx context.Context, start, end time.Time) time.Duration {
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(end) {
		end = deadline
	}
	return max(0, end.Sub(start))
}

type statsKey struct{}
type spanKey struct{}

// 每条调用链独立扣除子操作的完整耗时，并发素材只共享作品的统计增量。
type stageSpan struct{ children time.Duration }

func statsFrom(ctx context.Context) *stageStats {
	s, _ := ctx.Value(statsKey{}).(*stageStats)
	return s
}

func measure(ctx context.Context, key string) (context.Context, func()) {
	stats := statsFrom(ctx)
	if stats == nil {
		return ctx, func() {}
	}
	parent, _ := ctx.Value(spanKey{}).(*stageSpan)
	span := new(stageSpan)
	start := time.Now()
	return context.WithValue(ctx, spanKey{}, span), sync.OnceFunc(func() {
		elapsed := elapsedWithinBudget(ctx, start, time.Now())
		stats.add(key, elapsed-span.children)
		if parent != nil {
			parent.children += elapsed
		}
	})
}

type measuredArchive struct{ Archive }

func (a measuredArchive) Put(ctx context.Context, repo string, obj Object, digest string, data []byte) error {
	ctx, end := measure(ctx, "uploading")
	defer end()
	return a.Archive.Put(ctx, repo, obj, digest, data)
}

// 业务更新和统计增量共用事务。提交成功后才清除内存中的增量。
func commitStats(ctx context.Context, tx *sql.Tx, run uuid.UUID, id int64) error {
	s := statsFrom(ctx)
	if s == nil {
		return tx.Commit()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.write(ctx, tx, run, id); err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		return err
	}
	s.delta = nil
	return nil
}

// 结算计时到业务更新语句返回为止。
func (p Postgres) settleUpdate(ctx context.Context, run uuid.UUID, id int64, start time.Time, query string, args ...any) error {
	tx, err := p.DB.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer tx.Rollback()
	res, err := tx.ExecContext(ctx, query, args...)
	if err != nil {
		return err
	}
	n, err := res.RowsAffected()
	if err != nil {
		return err
	}
	if n == 0 {
		return tx.Commit()
	}
	statsFrom(ctx).add("settle", time.Since(start))
	return commitStats(ctx, tx, run, id)
}

const claimRetryStats = `stage_stats=CASE WHEN retry_since IS NULL OR retry_after IS NULL THEN stage_stats
 ELSE sync.merge_stage_stats(stage_stats,jsonb_build_object('waitRetry',jsonb_build_object(
 'samples',1,'totalMs',trunc(extract(epoch FROM retry_after-retry_since)*1000),
 'maxMs',trunc(extract(epoch FROM retry_after-retry_since)*1000)))) END,
 retry_since=NULL, retry_after=NULL`

func (s *stageStats) write(ctx context.Context, tx *sql.Tx, run uuid.UUID, id int64) error {
	if len(s.delta) > 0 {
		delta, err := json.Marshal(s.delta)
		if err != nil {
			return err
		}
		if _, err = tx.ExecContext(ctx, `UPDATE sync.collection_run_results SET stage_stats=sync.merge_stage_stats(stage_stats,$3::jsonb) WHERE run_id=$1 AND project_id=$2`, run, id, string(delta)); err != nil {
			return err
		}
	}
	return nil
}
