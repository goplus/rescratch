-- PR1 已保存索引但尚无完整元数据采样的目标可立即领取。保留失败和在途进度。
UPDATE discovery.targets t
SET next_check_at = t.last_success_at,
    observed_ref = coalesce(t.observed_ref, t.applied_ref),
    last_observed_at = coalesce(t.last_observed_at, t.last_success_at),
    applied_ref = NULL,
    last_success_at = NULL
WHERE t.task_type = 'scratch.project.metadata.v1'
  AND t.status = 'ungraded' AND t.next_check_at IS NULL
  AND t.last_success_at IS NOT NULL AND t.applied_ref IS NOT NULL
  AND t.heat_updated_at IS NULL AND t.retry_round = 0
  AND (t.observed_ref IS NULL OR t.observed_ref = t.applied_ref)
  AND (t.last_observed_at IS NULL OR t.last_observed_at = t.last_success_at)
  AND NOT EXISTS (SELECT 1 FROM discovery.submissions s WHERE s.target_id = t.target_id AND s.applied_at IS NULL);

CREATE INDEX inbox_heat_projects_idx ON discovery.inbox USING gin ((facts->'heat'));
CREATE INDEX inbox_heat_day_idx ON discovery.inbox(processed_at) WHERE facts ? 'heat';

-- 复访和复扫只读取已确认的汇总，避免每张新单重复解码历史逐项明细。
ALTER TABLE discovery.inbox
    ADD COLUMN follow_positive bigint GENERATED ALWAYS AS ((facts#>>'{follow,Positive}')::bigint) STORED,
    ADD COLUMN follow_total bigint GENERATED ALWAYS AS ((facts#>>'{follow,Total}')::bigint) STORED;
