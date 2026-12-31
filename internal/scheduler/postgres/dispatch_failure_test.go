package postgres

import (
	"errors"
	"testing"

	"github.com/lib/pq"
)

// 在独立测试库的不同写入点触发约束错误，核对同一事务内更早的写入也已撤销。
func TestReservationWriteFailures(t *testing.T) {
	for _, tc := range []struct {
		table string // 写入失败的位置
		check string // 拒绝本轮写入的约束
	}{
		{"resource_pools", "id <> 'scratch-projects' OR reserved=0"},
		{"task_attempts", "status <> 'created'"},
		{"tasks", "status <> 'ready'"},
		{"scheduling_groups", "fairness_reserved_usage=0"},
		{"scheduler_state", "normal_dispatch_count=0"},
	} {
		t.Run(tc.table, func(t *testing.T) {
			c, site := fixture(t)
			ctx := t.Context()
			ref := submit(t, site, "retry")
			alter := "ALTER TABLE scheduler." + tc.table
			if _, err := c.db.ExecContext(ctx, alter+" ADD CONSTRAINT fail_reservation CHECK ("+tc.check+")"); err != nil {
				t.Fatal(err)
			}
			v, err := c.claimOne(ctx)
			var pgErr *pq.Error
			if v != nil || !errors.As(err, &pgErr) || pgErr.Constraint != "fail_reservation" {
				t.Fatal(v, err)
			}
			checkHolds(t, c.db, 0)
			verifyEvents(t, site, "task_submitted")
			if _, err = c.db.ExecContext(ctx, alter+" DROP CONSTRAINT fail_reservation"); err != nil {
				t.Fatal(err)
			}
			v, err = c.claimOne(ctx)
			if err != nil || v == nil || v.Dispatch.TaskID != ref.TaskID {
				t.Fatal(v, err)
			}
			checkHolds(t, c.db, 1)
			var first bool
			if err = c.db.QueryRowContext(ctx, `SELECT attempt_no=1 FROM scheduler.task_attempts WHERE id=$1`, v.Dispatch.AttemptID).Scan(&first); err != nil || !first {
				t.Fatal(first, err)
			}
		})
	}
}
