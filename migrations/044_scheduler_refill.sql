-- 分组容量只查活跃任务，消耗窗口只读最近派发事件。
CREATE INDEX IF NOT EXISTS tasks_active_group_idx ON scheduler.tasks(group_id,status)
 WHERE status IN ('queued','leased','running');
CREATE INDEX IF NOT EXISTS events_recent_dispatch_idx ON scheduler.events(created_at,task_id)
 WHERE event_type='attempt_dispatched';
