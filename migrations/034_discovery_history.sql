ALTER TABLE discovery.inbox
    ADD COLUMN result_at timestamptz,
    ADD COLUMN has_confirmed boolean,
    ADD COLUMN all_resolved boolean,
    ADD COLUMN conflicting boolean GENERATED ALWAYS AS
        (coalesce(facts->>'conflict' = 'true', false)) STORED;

-- 只有首次应用的事件带逐项结果，重复终态不能再计一份样本。
UPDATE discovery.inbox
SET result_at = (facts->>'occurred_at')::timestamptz,
    has_confirmed = EXISTS (
        SELECT 1 FROM jsonb_array_elements(facts->'items') item
        WHERE item->>'Outcome' IN ('saved','unchanged','save_failed','inaccessible')
    ),
    all_resolved = NOT EXISTS (
        SELECT 1 FROM jsonb_array_elements(facts->'items') item
        WHERE item->>'Outcome' IN ('unknown','save_failed')
    )
WHERE processed_at IS NOT NULL AND facts ? 'items';

CREATE INDEX inbox_result_time_idx ON discovery.inbox(result_at) WHERE result_at IS NOT NULL;
CREATE INDEX inbox_conflict_idx ON discovery.inbox(task_id) WHERE conflicting;
CREATE INDEX submissions_origin_idx ON discovery.submissions ((estimate->'inputs'->>'OriginKey'));
