-- 在采集库原有的 sync 表上增加执行器字段，保留旧 Sync 的单轮限制。
-- 本迁移要求 006_service_boundaries.sql 已将采集表移入 sync schema，
-- 必须在 001 至 025 的采集表迁移完成后执行。
-- 任务和尝试编号只用于对账，不跨服务建立外键。

ALTER TABLE sync.collection_runs
    ADD COLUMN IF NOT EXISTS task_id uuid,
    ADD COLUMN IF NOT EXISTS attempt_id uuid,
    ADD COLUMN IF NOT EXISTS dispatch_id uuid,
    ADD COLUMN IF NOT EXISTS executor_id text,
    ADD COLUMN IF NOT EXISTS task_type text,
    ADD COLUMN IF NOT EXISTS payload jsonb,
    -- 保留派发时的数字字面量和纳秒时限，避免从 jsonb 和 timestamptz 反推身份。
    ADD COLUMN IF NOT EXISTS dispatch_json json,
    ADD COLUMN IF NOT EXISTS run_snapshot json,
    ADD COLUMN IF NOT EXISTS result_ref text,
    ADD COLUMN IF NOT EXISTS input_digest char(64),
    ADD COLUMN IF NOT EXISTS lease_id uuid,
    ADD COLUMN IF NOT EXISTS lease_expires_at timestamptz,
    ADD COLUMN IF NOT EXISTS checkpoint jsonb,
    ADD COLUMN IF NOT EXISTS checkpoint_version bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS actual_usage jsonb NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS actual_duration_ms bigint,
    ADD COLUMN IF NOT EXISTS report_sequence bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS report_payload jsonb,
    ADD COLUMN IF NOT EXISTS report_status text,
    ADD COLUMN IF NOT EXISTS report_retry_at timestamptz,
    ADD COLUMN IF NOT EXISTS report_failures integer NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS reported_at timestamptz;

-- 早期预览版把旧轮次标记为待回报。兼容升级和重复执行，只清除无派发身份的错误标记。
ALTER TABLE sync.collection_runs
    ALTER COLUMN report_status DROP DEFAULT,
    ALTER COLUMN report_status DROP NOT NULL;
UPDATE sync.collection_runs SET report_status = NULL
    WHERE dispatch_id IS NULL AND report_status IS NOT NULL;

-- 旧入口只领取 running。新执行器使用独立状态，兼容期不删除旧的单轮唯一索引。
ALTER TABLE sync.collection_runs
    DROP CONSTRAINT IF EXISTS collection_runs_status_check,
    ADD CONSTRAINT collection_runs_status_check CHECK (
        status IN ('succeeded', 'failed', 'cancelled')
        OR (dispatch_id IS NULL AND status = 'running')
        OR (dispatch_id IS NOT NULL AND status IN ('accepted', 'executing'))
        -- 与受理共用唯一键，保证对账时封存的编号不会因迟到请求而执行。
        OR (dispatch_id IS NOT NULL AND status = 'rejected' AND dispatch_json IS NULL AND run_snapshot IS NULL)),
    DROP CONSTRAINT IF EXISTS collection_runs_input_digest_check,
    ADD CONSTRAINT collection_runs_input_digest_check CHECK (input_digest IS NULL OR input_digest ~ '^[0-9a-f]{64}$'),
    DROP CONSTRAINT IF EXISTS collection_runs_checkpoint_version_check,
    ADD CONSTRAINT collection_runs_checkpoint_version_check CHECK (checkpoint_version >= 0),
    DROP CONSTRAINT IF EXISTS collection_runs_actual_duration_check,
    ADD CONSTRAINT collection_runs_actual_duration_check CHECK (actual_duration_ms IS NULL OR actual_duration_ms >= 0),
    DROP CONSTRAINT IF EXISTS collection_runs_report_sequence_check,
    ADD CONSTRAINT collection_runs_report_sequence_check CHECK (report_sequence >= 0),
    DROP CONSTRAINT IF EXISTS collection_runs_report_status_check,
    ADD CONSTRAINT collection_runs_report_status_check CHECK (report_status IS NULL OR
        (dispatch_id IS NOT NULL AND report_status IN ('pending', 'sent', 'failed', 'quarantined')));

CREATE UNIQUE INDEX IF NOT EXISTS collection_runs_dispatch_id_idx
    ON sync.collection_runs (dispatch_id) WHERE dispatch_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS collection_runs_task_attempt_idx
    ON sync.collection_runs (task_id, attempt_id) WHERE task_id IS NOT NULL;
DROP INDEX IF EXISTS sync.collection_runs_report_pending_idx;
CREATE INDEX collection_runs_report_pending_idx
    ON sync.collection_runs (executor_id, (COALESCE(report_retry_at, started_at)), run_id)
    WHERE dispatch_id IS NOT NULL AND report_status IN ('pending', 'failed');
CREATE INDEX IF NOT EXISTS collection_runs_recovery_idx
    ON sync.collection_runs (executor_id, started_at, run_id)
    WHERE dispatch_id IS NOT NULL AND status IN ('accepted', 'executing');
CREATE INDEX IF NOT EXISTS collection_runs_result_idx
    ON sync.collection_runs (result_ref, finished_at DESC, dispatch_id DESC)
    WHERE dispatch_id IS NOT NULL AND result_ref IS NOT NULL AND finished_at IS NOT NULL;

ALTER TABLE sync.collection_run_results
    ADD COLUMN IF NOT EXISTS task_type text,
    ADD COLUMN IF NOT EXISTS item_key text,
    ADD COLUMN IF NOT EXISTS result_version bigint NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS result_detail jsonb,
    ADD COLUMN IF NOT EXISTS stage_input json,
    ADD COLUMN IF NOT EXISTS outcome text,
    ADD COLUMN IF NOT EXISTS result_ref text,
    ADD COLUMN IF NOT EXISTS receipt_ref text;

ALTER TABLE sync.collection_run_results
    DROP CONSTRAINT IF EXISTS collection_run_results_result_version_check,
    ADD CONSTRAINT collection_run_results_result_version_check CHECK (result_version > 0);

DROP INDEX IF EXISTS sync.collection_run_results_result_ref_idx;
CREATE INDEX collection_run_results_result_ref_idx
    ON sync.collection_run_results (result_ref, project_id) WHERE result_ref IS NOT NULL;
CREATE INDEX IF NOT EXISTS collection_run_results_item_idx
    ON sync.collection_run_results (run_id, task_type, item_key) WHERE item_key IS NOT NULL;
