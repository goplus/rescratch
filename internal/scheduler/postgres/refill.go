package postgres

import (
	"context"
	"time"

	api "github.com/goplus/rescratch/api/scheduler"
)

// 一次快照同时读取分组容量、可选数和最近一个补齐窗口内的实际派发数。
// 状态用于预取，最终是否受理由 SubmitTask 持锁裁决。
func (s *site) GetGroupStatus(ctx context.Context, id string, window time.Duration) (v api.GroupStatus, err error) {
	var enabled, blocked bool
	err = s.db.QueryRowContext(ctx, `
 SELECT g.enabled,coalesce(p.blocked,false),p.resume,
 count(t.id) FILTER (WHERE t.status='queued' AND t.task_type=g.task_type
 AND greatest(t.eligible_at,t.retry_at)<=statement_timestamp()
 AND NOT EXISTS (SELECT 1 FROM scheduler.resource_pools w
   WHERE w.id=ANY(k.resource_pool_ids) AND w.mode='window' AND w.window_ends_at>statement_timestamp()
   AND coalesce((t.estimated_usage->>w.resource)::bigint,(k.default_usage->>w.resource)::bigint,9223372036854775807)>w.capacity-w.consumed-w.reserved)
 AND NOT EXISTS(SELECT 1 FROM scheduler.task_attempts a WHERE a.task_id=t.id AND a.settled_at IS NULL)),
 CASE WHEN g.queue_capacity IS NOT NULL THEN greatest(0,g.queue_capacity-count(t.id)) END,
 (SELECT count(*) FROM scheduler.events e JOIN scheduler.tasks x ON x.id=e.task_id
 WHERE x.group_id=g.id AND e.event_type='attempt_dispatched'
 AND e.created_at>=statement_timestamp()-$2*interval '1 millisecond')
 FROM scheduler.scheduling_groups g JOIN scheduler.task_types k ON k.id=g.task_type
 LEFT JOIN LATERAL (
 SELECT bool_or(NOT enabled OR cooldown_until>statement_timestamp() OR
 (mode='window' AND consumed>=capacity-reserved AND window_ends_at>statement_timestamp())) blocked,
 max(greatest(cooldown_until,CASE WHEN mode='window' AND consumed>=capacity-reserved THEN window_ends_at END)) resume
 FROM scheduler.resource_pools WHERE id=ANY(k.resource_pool_ids)
 ) p ON true
 LEFT JOIN scheduler.tasks t ON t.group_id=g.id AND t.status IN ('queued','leased','running')
 AND (t.status<>'queued' OR t.expires_at IS NULL OR t.expires_at>statement_timestamp())
 WHERE g.id=$1 GROUP BY g.id,p.blocked,p.resume`, id, window.Milliseconds()).Scan(&enabled, &blocked, &v.RetryAt, &v.Selectable, &v.Remaining, &v.Dispatched)
	if err != nil {
		return v, err
	}
	switch {
	case !enabled:
		v.Paused = "disabled"
		v.Selectable = 0
		v.RetryAt = nil
	case blocked:
		v.Paused = "pool"
		v.Selectable = 0
	default:
		v.RetryAt = nil
		if v.Remaining != nil && *v.Remaining == 0 {
			v.Paused = "queue_full"
			v.RetryAt = new(time.Now().UTC().Add(time.Second))
		}
	}
	return v, nil
}
