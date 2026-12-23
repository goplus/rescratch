-- 重试退避独立于提交方的不可变 eligible_at，不改变工作键或输入摘要。
ALTER TABLE scheduler.tasks ADD COLUMN IF NOT EXISTS retry_at timestamptz;

-- 校准系数变化时只重估受影响类型的等待任务。
CREATE INDEX IF NOT EXISTS tasks_queued_type_idx ON scheduler.tasks (task_type, id) WHERE status = 'queued';
