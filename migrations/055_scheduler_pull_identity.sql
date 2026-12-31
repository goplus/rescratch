-- 预留只占组和共享池，领取成功时才绑定节点并开始计时。
ALTER TABLE scheduler.executors ALTER COLUMN endpoint DROP NOT NULL;
ALTER TABLE scheduler.task_attempts ALTER COLUMN executor_id DROP NOT NULL;
ALTER TABLE scheduler.task_attempts ADD CONSTRAINT attempts_pull_owner CHECK (
    executor_id IS NOT NULL OR
    (status IN ('created','expired') AND lease_expires_at IS NULL AND reservation_refs @> '{"pull":true}')
);
CREATE INDEX attempts_pull_expiry_idx ON scheduler.task_attempts (lease_expires_at)
    WHERE settled_at IS NULL AND reservation_refs @> '{"pull":true}';

-- 保留执行器首次上报的原始状态，区分可重试失败与永久失败。
ALTER TABLE scheduler.task_attempts ADD COLUMN push_state text
    CHECK (push_state IN ('succeeded','cancelled','retryable_failed','permanent_failed'));
