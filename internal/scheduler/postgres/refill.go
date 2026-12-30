package postgres

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/goplus/rescratch/internal/scheduler"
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
	deliveries, err := c.ReserveBatch(ctx, ReserveOptions{Sessions: sessions, Limit: limit, Ready: true})
	if err != nil {
		return 0, err
	}
	items := make([]scheduler.ReadyItem, 0, len(deliveries))
	for _, d := range deliveries {
		if d == nil || d.Dispatch.LeaseExpiresAt == nil {
			return 0, errors.New("ready delivery missing lease")
		}
		var body struct {
			ProjectID int64 `json:"project_id"`
		}
		_ = json.Unmarshal(d.Dispatch.Payload, &body)
		items = append(items, scheduler.ReadyItem{ItemID: d.Dispatch.TaskID, ProjectID: body.ProjectID, TaskType: d.Dispatch.TaskType, Payload: d.Dispatch.Payload, LeaseID: d.Dispatch.LeaseID, LeaseExpiresAt: d.Dispatch.LeaseExpiresAt.UTC()})
	}
	added := 0
	for _, item := range items {
		if c.ready.Contains(item.ItemID) {
			continue
		}
		if err := c.ready.Push(item); err != nil {
			if errors.Is(err, scheduler.ErrReadyItemDuplicate) {
				continue
			}
			return added, err
		}
		added++
	}
	return added, nil
}
