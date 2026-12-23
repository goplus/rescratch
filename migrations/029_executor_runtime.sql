-- Executor runtime fields are additive. Apply this migration after the
-- scheduler core tables exist. The old single-round worker index remains
-- until that worker is fully retired.
-- The sync schema name is intentionally retained for compatibility.

ALTER TABLE sync.collection_runs
    ADD COLUMN IF NOT EXISTS task_id uuid,
    ADD COLUMN IF NOT EXISTS attempt_id uuid,
    ADD COLUMN IF NOT EXISTS dispatch_id uuid,
    ADD COLUMN IF NOT EXISTS executor_id text,
    ADD COLUMN IF NOT EXISTS task_type text,
    ADD COLUMN IF NOT EXISTS payload jsonb,
    ADD COLUMN IF NOT EXISTS input_digest char(64),
    ADD COLUMN IF NOT EXISTS lease_id uuid,
    ADD COLUMN IF NOT EXISTS lease_expires_at timestamptz,
    ADD COLUMN IF NOT EXISTS checkpoint jsonb,
    ADD COLUMN IF NOT EXISTS checkpoint_version bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS actual_usage jsonb NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN IF NOT EXISTS actual_duration_ms bigint,
    ADD COLUMN IF NOT EXISTS report_sequence bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS report_payload jsonb,
    ADD COLUMN IF NOT EXISTS report_status text NOT NULL DEFAULT 'pending',
    ADD COLUMN IF NOT EXISTS reported_at timestamptz;

ALTER TABLE sync.collection_runs
    DROP CONSTRAINT IF EXISTS collection_runs_input_digest_check,
    ADD CONSTRAINT collection_runs_input_digest_check CHECK (input_digest IS NULL OR input_digest ~ '^[0-9a-f]{64}$'),
    DROP CONSTRAINT IF EXISTS collection_runs_checkpoint_version_check,
    ADD CONSTRAINT collection_runs_checkpoint_version_check CHECK (checkpoint_version >= 0),
    DROP CONSTRAINT IF EXISTS collection_runs_actual_duration_check,
    ADD CONSTRAINT collection_runs_actual_duration_check CHECK (actual_duration_ms IS NULL OR actual_duration_ms >= 0),
    DROP CONSTRAINT IF EXISTS collection_runs_report_sequence_check,
    ADD CONSTRAINT collection_runs_report_sequence_check CHECK (report_sequence >= 0),
    DROP CONSTRAINT IF EXISTS collection_runs_report_status_check,
    ADD CONSTRAINT collection_runs_report_status_check CHECK (report_status IN ('pending', 'sent', 'failed'));

-- Keep the legacy Sync invariant while rescratch-sync remains a supported
-- compatibility entrypoint. Remove this index only in the migration that
-- retires the old single-round submission path.
CREATE UNIQUE INDEX IF NOT EXISTS sync.collection_runs_one_running_idx
    ON sync.collection_runs ((true)) WHERE status = 'running';

CREATE UNIQUE INDEX IF NOT EXISTS collection_runs_dispatch_id_idx
    ON sync.collection_runs (dispatch_id) WHERE dispatch_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS collection_runs_task_attempt_idx
    ON sync.collection_runs (task_id, attempt_id) WHERE task_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS collection_runs_report_pending_idx
    ON sync.collection_runs (started_at, run_id) WHERE report_status <> 'sent';

ALTER TABLE sync.collection_run_results
    ADD COLUMN IF NOT EXISTS task_type text,
    ADD COLUMN IF NOT EXISTS item_key text,
    ADD COLUMN IF NOT EXISTS result_version bigint NOT NULL DEFAULT 1,
    ADD COLUMN IF NOT EXISTS result_detail jsonb,
    ADD COLUMN IF NOT EXISTS outcome text,
    ADD COLUMN IF NOT EXISTS result_ref text,
    ADD COLUMN IF NOT EXISTS receipt_ref text;

ALTER TABLE sync.collection_run_results
    DROP CONSTRAINT IF EXISTS collection_run_results_result_version_check,
    ADD CONSTRAINT collection_run_results_result_version_check CHECK (result_version > 0);

CREATE INDEX IF NOT EXISTS collection_run_results_result_ref_idx
    ON sync.collection_run_results (result_ref) WHERE result_ref IS NOT NULL;
CREATE INDEX IF NOT EXISTS collection_run_results_item_idx
    ON sync.collection_run_results (run_id, task_type, item_key) WHERE item_key IS NOT NULL;
