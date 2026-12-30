package postgres

import (
	"context"
	"errors"
)

// ActiveSessions 返回仍在心跳有效期内的执行器会话，填充器只为这些节点预留任务。
func (c *Core) ActiveSessions(ctx context.Context) (map[string]string, error) {
	rows, err := c.db.QueryContext(ctx, `SELECT id,session_id FROM scheduler.executors
 WHERE enabled AND session_id IS NOT NULL AND last_heartbeat_at >= clock_timestamp()-$1*interval '1 microsecond'`, c.policy.HeartbeatTTL.Microseconds())
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	sessions := make(map[string]string)
	for rows.Next() {
		var id, session string
		if err := rows.Scan(&id, &session); err != nil {
			return nil, err
		}
		sessions[id] = session
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return sessions, nil
}

// RefillReady 按水位预调度任务。选择、资源预留和入队复用现有批量事务，
// Pull 请求只读取已经排好序的内存队列。
func (c *Core) RefillReady(ctx context.Context, lowWatermark, targetWatermark, batchSize, maxSize int, sessions map[string]string) (int, error) {
	if lowWatermark < 0 || targetWatermark < lowWatermark || batchSize < 1 || maxSize < targetWatermark {
		return 0, errors.New("invalid ready queue watermarks")
	}
	depth := c.ready.Depth()
	if depth >= lowWatermark {
		return 0, nil
	}
	limit := min(targetWatermark-depth, min(batchSize, maxSize-depth))
	if limit <= 0 {
		return 0, nil
	}
	if sessions == nil {
		var err error
		sessions, err = c.ActiveSessions(ctx)
		if err != nil {
			return 0, err
		}
	}
	deliveries, err := c.ReserveReadyBatch(ctx, ReserveOptions{Sessions: sessions, Limit: limit})
	if err != nil {
		return 0, err
	}
	return deliveries, nil
}
