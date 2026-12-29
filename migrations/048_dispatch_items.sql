-- 同一张 Core 任务的成员仍独立维护代次、估算和补偿历史。
ALTER TABLE discovery.submissions ADD COLUMN batch_key text, ADD COLUMN dispatch_key text;
-- 成员在 Core 受理前不绑定任务，只有批头和旧单项参与待提交唯一约束。
DROP INDEX discovery.submissions_waiting_group_idx;
CREATE UNIQUE INDEX submissions_waiting_group_idx
    ON discovery.submissions((spec->>'submitter'), (spec->>'group'))
    WHERE task_id IS NULL AND applied_at IS NULL AND batch_key IS NULL;
CREATE INDEX submissions_batch_members_idx ON discovery.submissions(batch_key,work_key) WHERE batch_key IS NOT NULL;
CREATE TABLE discovery.dispatch_batches (
    work_key text PRIMARY KEY,
    group_name text NOT NULL,
    member_count integer NOT NULL DEFAULT 0,
    sealed boolean NOT NULL DEFAULT false,
    task_id text UNIQUE,
    retry_at timestamptz,
    rejected boolean NOT NULL DEFAULT false
);
CREATE UNIQUE INDEX dispatch_waiting_group_idx ON discovery.dispatch_batches(group_name)
    WHERE task_id IS NULL AND NOT rejected;
ALTER TABLE discovery.submissions ADD CONSTRAINT submission_batch_fk FOREIGN KEY(batch_key)
    REFERENCES discovery.dispatch_batches(work_key);

-- 集合用最晚到期时间，分拆和补偿仍使用成员的精确观测时间。
ALTER TABLE discovery.pending_ids ADD COLUMN observations jsonb;
CREATE INDEX pending_ids_unclaimed_due_idx ON discovery.pending_ids(next_check_at,set_id)
    WHERE claimed_by IS NULL AND next_check_at IS NOT NULL;

-- 每个 UTC 截止日共享一份排名。空样本也会写入三条无穷大哨兵。
CREATE TABLE discovery.heat_ranks (
    cutoff timestamptz NOT NULL,
    metric int NOT NULL,
    rate float8 NOT NULL,
    smaller bigint NOT NULL,
    total bigint NOT NULL,
    PRIMARY KEY(cutoff,metric,rate)
);

-- 匹配复访、评论、归档和修复按组领取时的排序，避免每次预取都重排目标表。
CREATE INDEX targets_task_due_idx ON discovery.targets(task_type,next_check_at,target_id)
    WHERE next_check_at IS NOT NULL;
CREATE INDEX submissions_active_target_idx ON discovery.submissions(target_id)
    WHERE target_id IS NOT NULL AND applied_at IS NULL;
CREATE INDEX collection_comments_history_idx ON discovery.collection_facts(project_id,occurred_at)
    WHERE group_name='scratch-comments' AND NOT conflicted;
