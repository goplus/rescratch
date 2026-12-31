-- Scheduler Core 紧凑库。旧数据库不迁移，新的数据库只保留任务事实表。
ALTER TABLE scheduler.tasks DROP CONSTRAINT IF EXISTS tasks_group_id_fkey;

ALTER TABLE scheduler.tasks
    ADD COLUMN IF NOT EXISTS lease_id uuid,
    ADD COLUMN IF NOT EXISTS dispatch_id uuid,
    ADD COLUMN IF NOT EXISTS attempt_id uuid,
    ADD COLUMN IF NOT EXISTS executor_id text,
    ADD COLUMN IF NOT EXISTS lease_expires_at timestamptz,
    ADD COLUMN IF NOT EXISTS retry_count integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_report_seq bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS checkpoint jsonb,
    ADD COLUMN IF NOT EXISTS checkpoint_version bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS actual_usage jsonb NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS duration_ms bigint,
    ADD COLUMN IF NOT EXISTS result jsonb,
    ADD COLUMN IF NOT EXISTS result_ref text,
    ADD COLUMN IF NOT EXISTS error_code text,
    ADD COLUMN IF NOT EXISTS error_message text,
    ADD COLUMN IF NOT EXISTS finished_at timestamptz,
    ADD COLUMN IF NOT EXISTS result_accepted_at timestamptz,
    ADD COLUMN IF NOT EXISTS push_state text;

ALTER TABLE scheduler.tasks DROP CONSTRAINT IF EXISTS tasks_status_check;
-- 尚未交给执行器的旧预调度项可重新领取，已生效的租约保持不变。
UPDATE scheduler.tasks SET status='queued',dispatch_id=NULL,lease_id=NULL,attempt_id=NULL
    WHERE status='ready';
ALTER TABLE scheduler.tasks DROP COLUMN IF EXISTS ready_sequence,
    DROP COLUMN IF EXISTS ready_at, DROP COLUMN IF EXISTS result_delivered_at,
    DROP COLUMN IF EXISTS pull_receipts, DROP COLUMN IF EXISTS pull_receipts_until;
DROP SEQUENCE IF EXISTS scheduler.ready_sequence_seq;
ALTER TABLE scheduler.tasks ADD CONSTRAINT tasks_status_check CHECK (status IN
    ('queued','leased','running','succeeded','failed','cancelled','expired'));
ALTER TABLE scheduler.tasks DROP CONSTRAINT IF EXISTS tasks_payload_check;
ALTER TABLE scheduler.tasks ADD CONSTRAINT tasks_payload_check CHECK (payload IS JSON WITH UNIQUE KEYS AND json_typeof(payload) <> 'null');
ALTER TABLE scheduler.tasks DROP CONSTRAINT IF EXISTS tasks_usage_check;
ALTER TABLE scheduler.tasks ADD CONSTRAINT tasks_usage_check CHECK (scheduler.valid_usage(estimated_usage));

DROP INDEX IF EXISTS scheduler.tasks_ready_idx;
DROP INDEX IF EXISTS scheduler.tasks_queued_type_idx;
-- 大量未来任务排队时，空领取按最早可执行时间定位。
CREATE INDEX IF NOT EXISTS tasks_available_idx ON scheduler.tasks
    (eligible_at) WHERE status='queued';
DROP INDEX IF EXISTS scheduler.tasks_waiting_expiry_idx;
DROP INDEX IF EXISTS scheduler.tasks_result_pending_idx;
CREATE INDEX IF NOT EXISTS tasks_pull_idx ON scheduler.tasks
    ((coalesce(due_at,eligible_at)),created_at,id) WHERE status='queued';
CREATE INDEX IF NOT EXISTS tasks_lease_expiry_idx ON scheduler.tasks (lease_expires_at)
    WHERE status IN ('leased','running');
-- 旧表不再属于新库契约。CASCADE 一并移除旧外键和旧索引。
DROP TABLE IF EXISTS scheduler.events CASCADE;
DROP TABLE IF EXISTS scheduler.task_attempts CASCADE;
DROP TABLE IF EXISTS scheduler.estimator_states CASCADE;
DROP TABLE IF EXISTS scheduler.task_types CASCADE;
DROP TABLE IF EXISTS scheduler.executors CASCADE;
DROP TABLE IF EXISTS scheduler.resource_pools CASCADE;
DROP TABLE IF EXISTS scheduler.scheduling_groups CASCADE;
DROP TABLE IF EXISTS scheduler.scheduler_state CASCADE;
ALTER TABLE scheduler.tasks ADD COLUMN IF NOT EXISTS session_id text;

-- 终态仍占用作品，直到站点确认。ACK 在原行保留有期限的重放凭据。
CREATE UNIQUE INDEX IF NOT EXISTS tasks_project_pending_idx
    ON scheduler.tasks (submitter, task_type, (payload->>'project_id'))
    WHERE result_accepted_at IS NULL
      AND task_type IN ('scratch.project.metadata.v1','scratch.project.collect.v1')
      AND payload->>'project_id' IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_delivery_idx
    ON scheduler.tasks (submitter, (coalesce(finished_at,created_at)), id)
    WHERE result_accepted_at IS NULL AND status IN ('succeeded','failed','cancelled','expired');
CREATE INDEX IF NOT EXISTS tasks_ack_gc_idx
    ON scheduler.tasks ((greatest(result_accepted_at,eligible_at)),id)
    WHERE result_accepted_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_capacity_idx ON scheduler.tasks (group_id)
    WHERE status IN ('queued','leased','running');
