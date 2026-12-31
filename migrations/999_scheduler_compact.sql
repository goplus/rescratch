-- Scheduler Core 紧凑库。旧数据库不迁移，新的数据库只保留任务事实表。
ALTER TABLE scheduler.tasks DROP CONSTRAINT IF EXISTS tasks_group_id_fkey;

ALTER TABLE scheduler.tasks
    ADD COLUMN IF NOT EXISTS ready_sequence bigint,
    ADD COLUMN IF NOT EXISTS ready_at timestamptz,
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
ALTER TABLE scheduler.tasks ADD CONSTRAINT tasks_status_check CHECK (status IN
    ('queued','ready','leased','running','succeeded','failed','cancelled','expired'));
ALTER TABLE scheduler.tasks DROP CONSTRAINT IF EXISTS tasks_payload_check;
ALTER TABLE scheduler.tasks ADD CONSTRAINT tasks_payload_check CHECK (payload IS JSON WITH UNIQUE KEYS AND json_typeof(payload) <> 'null');
ALTER TABLE scheduler.tasks DROP CONSTRAINT IF EXISTS tasks_usage_check;
ALTER TABLE scheduler.tasks ADD CONSTRAINT tasks_usage_check CHECK (scheduler.valid_usage(estimated_usage));

CREATE SEQUENCE IF NOT EXISTS scheduler.ready_sequence_seq;
ALTER TABLE scheduler.tasks ALTER COLUMN ready_sequence SET DEFAULT nextval('scheduler.ready_sequence_seq');
CREATE INDEX IF NOT EXISTS tasks_ready_sequence_idx ON scheduler.tasks (ready_sequence,id) WHERE status='ready';
CREATE INDEX IF NOT EXISTS tasks_pull_idx ON scheduler.tasks (status,eligible_at,ready_sequence,id)
    WHERE status IN ('queued','ready');
CREATE INDEX IF NOT EXISTS tasks_lease_expiry_idx ON scheduler.tasks (lease_expires_at)
    WHERE status IN ('leased','running');
CREATE INDEX IF NOT EXISTS tasks_result_pending_idx ON scheduler.tasks (result_accepted_at,updated_at)
    WHERE status IN ('succeeded','failed','cancelled','expired') AND result_accepted_at IS NULL;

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
ALTER TABLE scheduler.tasks ADD COLUMN IF NOT EXISTS result_delivered_at timestamptz;
CREATE UNIQUE INDEX IF NOT EXISTS tasks_project_pending_idx
    ON scheduler.tasks (submitter, task_type, (payload->>'project_id'))
    WHERE result_accepted_at IS NULL
      AND task_type IN ('scratch.project.metadata.v1','scratch.project.collect.v1')
      AND payload->>'project_id' IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_delivery_idx
    ON scheduler.tasks (submitter, (coalesce(result_delivered_at,finished_at,created_at)), id)
    WHERE result_accepted_at IS NULL AND status IN ('succeeded','failed','cancelled','expired');
CREATE INDEX IF NOT EXISTS tasks_ack_gc_idx
    ON scheduler.tasks ((greatest(result_accepted_at,eligible_at)),id)
    WHERE result_accepted_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_capacity_idx ON scheduler.tasks (group_id)
    WHERE status IN ('queued','ready','leased','running');

-- 每批非空领取仅在首个任务行短期保存一份响应。重试再次领取时旧请求仍可重放。
ALTER TABLE scheduler.tasks ADD COLUMN IF NOT EXISTS pull_receipts jsonb,
    ADD COLUMN IF NOT EXISTS pull_receipts_until timestamptz;
CREATE INDEX IF NOT EXISTS tasks_pull_receipts_idx ON scheduler.tasks USING gin (pull_receipts)
    WHERE pull_receipts IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_pull_gc_idx ON scheduler.tasks (pull_receipts_until)
    WHERE pull_receipts_until IS NOT NULL;
CREATE INDEX IF NOT EXISTS tasks_waiting_expiry_idx ON scheduler.tasks (expires_at)
    WHERE status IN ('queued','ready') AND expires_at IS NOT NULL;
