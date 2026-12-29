package postgres

import (
	"context"
	"database/sql"
	"time"

	d "github.com/goplus/rescratch/internal/discovery"
	"github.com/lib/pq"
)

// 与游标同事务保存缺口。游标失效时固定核对范围，重放期间新提交的任务由订阅继续跟踪。
func trackGaps(ctx context.Context, tx *sql.Tx, old d.EventCursor, page d.EventPage, received, invalid []string, unknown bool) error {
	replay := page.CursorReset || old.Replaying
	revision := old.Revision + 1
	if page.CursorReset || unknown || len(invalid) > 0 {
		_, err := tx.ExecContext(ctx, `UPDATE discovery.submissions s SET repair_revision=$1,repair_after=NULL
 WHERE batch_key IS NULL AND applied_at IS NULL AND task_id IS NOT NULL AND ($2 OR task_id=ANY($3))
 AND NOT EXISTS (SELECT FROM discovery.inbox i WHERE i.task_id=s.task_id)`, revision, page.CursorReset || unknown, pq.Array(invalid))
		if err != nil {
			return err
		}
	}
	if replay || old.RepairRevision != nil {
		// 已见非终态的任务若稍后完成，终态会出现在后续页。不能抹掉同页非法终态。
		if replay {
			for _, id := range page.Active {
				received = append(received, string(id))
			}
		}
		if len(received) > 0 {
			_, err := tx.ExecContext(ctx, `UPDATE discovery.submissions SET repair_revision=NULL,repair_after=NULL
 WHERE repair_revision IS NOT NULL AND task_id=ANY($1) AND NOT (task_id=ANY(coalesce($2::text[],'{}')))`, pq.Array(received), pq.Array(invalid))
			if err != nil {
				return err
			}
		}
	}
	_, err := tx.ExecContext(ctx, `UPDATE discovery.event_cursors SET next_cursor=$2,revision=revision+1,
 repair_revision=CASE WHEN $3 THEN revision+1 ELSE repair_revision END,replaying=$4 WHERE subscription_id=$1`,
		old.SubscriptionID, page.NextCursor, page.CursorReset || unknown || len(invalid) > 0, replay && page.Full)
	return err
}

func (s *Store) RepairTasks(ctx context.Context, now time.Time, limit int) ([]d.TaskID, error) {
	rows, err := s.DB.QueryContext(ctx, `SELECT task_id FROM discovery.submissions WHERE repair_revision IS NOT NULL
 AND (repair_after IS NULL OR repair_after<=$1) ORDER BY repair_after NULLS FIRST,work_key LIMIT $2`, now, limit)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var ids []d.TaskID
	for rows.Next() {
		var id d.TaskID
		if err := rows.Scan(&id); err != nil {
			return nil, err
		}
		ids = append(ids, id)
	}
	return ids, rows.Err()
}

func (s *Store) RecordRepairs(ctx context.Context, c d.EventCursor, done, retry []d.TaskID, now time.Time) error {
	_, err := s.DB.ExecContext(ctx, `UPDATE discovery.submissions SET
 repair_revision=CASE WHEN task_id=ANY($1) THEN NULL ELSE repair_revision END,
 repair_after=CASE WHEN task_id=ANY($2) THEN $3::timestamptz END
 WHERE repair_revision<=$4 AND (task_id=ANY($1) OR task_id=ANY($2))`, pq.Array(done), pq.Array(retry), now.Add(30*time.Second), c.RepairRevision)
	return err
}
