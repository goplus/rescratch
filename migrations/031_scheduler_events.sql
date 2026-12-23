-- 保留事件原提交方，按提交方和序号续读，节点级事件没有提交方。
ALTER TABLE scheduler.events ADD COLUMN submitter text;
UPDATE scheduler.events e SET submitter=t.submitter FROM scheduler.tasks t WHERE e.task_id=t.id;
CREATE INDEX events_submitter_sequence_idx ON scheduler.events (submitter, sequence) WHERE submitter IS NOT NULL;
-- 有限额的组还需为可能回队的在途任务保留名额。
CREATE INDEX tasks_inflight_group_idx ON scheduler.tasks (group_id) WHERE status IN ('leased','running');
