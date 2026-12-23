package postgres

import (
	"context"
	"database/sql"
	"fmt"

	api "github.com/goplus/rescratch/api/scheduler"
	"github.com/goplus/rescratch/internal/scheduler"
	"github.com/lib/pq"
)

// 已结算部分按窗口重开，在途预留跨窗保留。每笔增量归入 Core 确认它的窗口。
func advanceWindows(ctx context.Context, tx *sql.Tx) error {
	_, err := tx.ExecContext(ctx, `UPDATE scheduler.scheduling_groups
      SET fairness_settled_usage=0,fairness_window_started_at=statement_timestamp(),updated_at=statement_timestamp()
      WHERE fairness_window_started_at+fairness_window_ms*interval '1 millisecond'<=statement_timestamp();
    UPDATE scheduler.resource_pools SET consumed=0,window_started_at=statement_timestamp(),
      window_ends_at=statement_timestamp()+window_ms*interval '1 millisecond',updated_at=statement_timestamp()
      WHERE mode='window' AND window_ends_at<=statement_timestamp()`)
	return err
}

// 同一读数只收新增量，先抵未结预留，再记超额。共享并发直至终态才释放。
func chargePools(ctx context.Context, tx *sql.Tx, v dispatchRecord, previous api.ResourceVector, r api.ExecutionReport) error {
	pools := make(map[string]scheduler.ResourcePool, len(v.holds))
	if err := each(ctx, tx, selectPool+` WHERE id=ANY($1)`, func(row scanner) error {
		p, err := scanPool(row)
		if err == nil {
			pools[p.ID] = p
		}
		return err
	}, pq.Array(v.Dispatch.ResourcePoolIDs)); err != nil {
		return err
	}
	for _, h := range v.holds {
		p, ok := pools[h.ID]
		if !ok {
			return fmt.Errorf("%w: missing pool %q", ErrInvalidReport, h.ID)
		}
		var delta, release int64
		switch p.Mode {
		case "rate":
			continue
		case "concurrency":
			if terminal(r.State) {
				release = h.Amount
			}
		case "window":
			if h.Window == nil || p.WindowStartedAt == nil || p.WindowStartedAt.Before(*h.Window) {
				return fmt.Errorf("%w: reservation window mismatch for pool %q", ErrInvalidReport, h.ID)
			}
			old := previous[p.Resource]
			actual, known := r.ActualUsage[p.Resource]
			if !known && terminal(r.State) {
				// 预算缺测保守地按原承诺扣减，结果和校准仍保留缺测。
				actual = h.Amount
			}
			delta = actual - old
			remaining := max(0, h.Amount-old)
			release = min(remaining, delta)
			if terminal(r.State) {
				release = remaining
			}
		}
		if release == 0 && delta == 0 {
			continue
		}
		if err := requireRelease(tx.ExecContext(ctx, `UPDATE scheduler.resource_pools SET
            reserved=reserved-$2,consumed=LEAST(consumed::numeric+$3,9223372036854775807)::bigint,updated_at=clock_timestamp()
            WHERE id=$1 AND reserved>=$2`, h.ID, release, delta)); err != nil {
			return err
		}
	}
	if r.ErrorCode == "RATE_LIMITED" {
		// 只能冷却本次派发绑定过的作用域。RUN_ACTIVE 不影响其他节点。
		result, err := tx.ExecContext(ctx, `UPDATE scheduler.resource_pools SET
            cooldown_until=GREATEST(cooldown_until,$2),updated_at=clock_timestamp()
            WHERE scope_id=$1 AND EXISTS (SELECT 1 FROM scheduler.resource_pools
            WHERE scope_id=$1 AND id=ANY($3))`, r.ScopeID, r.RetryAt, pq.Array(v.Dispatch.ResourcePoolIDs))
		if err != nil {
			return err
		}
		if n, err := result.RowsAffected(); err != nil {
			return err
		} else if n == 0 {
			return ErrInvalidReport
		}
	}
	return nil
}
