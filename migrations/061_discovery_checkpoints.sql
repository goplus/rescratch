-- 旧区间沿用已保存的降序游标。未安排复扫的已完成区间保持停止。
ALTER TABLE discovery.scan_ranges
    ADD COLUMN scan_round bigint NOT NULL DEFAULT 1 CHECK (scan_round > 0),
    ADD COLUMN next_scan_at timestamptz,
    ADD COLUMN pending_window jsonb,
    ADD COLUMN revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0),
    ADD COLUMN retry_at timestamptz,
    ADD CONSTRAINT scan_window_active CHECK (
        pending_window IS NULL OR
        (next_id >= low_id AND jsonb_typeof(pending_window) = 'object')
    );
CREATE INDEX scan_ranges_due_idx ON discovery.scan_ranges(next_scan_at)
    WHERE next_id < low_id AND next_scan_at IS NOT NULL;

-- 新路径只读已覆盖的 ID，存量计划核验完成前不切换服务入口。
CREATE TABLE discovery.project_state (
    project_id bigint PRIMARY KEY CHECK (project_id > 0),
    mode text NOT NULL CHECK (mode IN ('discovery','refresh','rescan')),
    phase text NOT NULL CHECK (phase IN ('waiting','submitting','accepted','ack_pending','retry','review')),
    interval_level smallint CHECK (interval_level BETWEEN 1 AND 5),
    next_check_at timestamptz,
    generation bigint GENERATED ALWAYS AS IDENTITY,
    work_key text,
    task_id text,
    retry_at timestamptz,
    after_ack text,
    submit_spec jsonb,
    CHECK (phase <> 'waiting' OR (mode = 'refresh' AND next_check_at IS NOT NULL AND interval_level IS NOT NULL))
);
CREATE INDEX project_state_due_idx ON discovery.project_state(next_check_at, project_id)
    WHERE phase = 'waiting';
CREATE INDEX project_state_retry_idx ON discovery.project_state(retry_at, project_id)
    WHERE retry_at IS NOT NULL;
