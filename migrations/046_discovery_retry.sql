-- 失败只延后该目标。瞬时故障的退避与确定性错误的死信次数分开。
ALTER TABLE discovery.inbox ADD COLUMN apply_after timestamptz,
    ADD COLUMN retry_delay_seconds integer NOT NULL DEFAULT 0;
CREATE INDEX inbox_deferred_idx ON discovery.inbox(apply_after,task_id)
    WHERE processed_at IS NULL AND apply_after IS NOT NULL;

-- 每次只处理仍有缺口的原单，已核对的任务不因同批其他任务失败而重查。
ALTER TABLE discovery.submissions ADD COLUMN repair_revision bigint,
    ADD COLUMN repair_after timestamptz;
CREATE INDEX submissions_repair_idx ON discovery.submissions(repair_after,work_key)
    WHERE repair_revision IS NOT NULL;
-- 兼容已执行 045 且存在未完成补查的实例。
UPDATE discovery.submissions SET repair_revision=(SELECT max(repair_revision) FROM discovery.event_cursors)
WHERE applied_at IS NULL AND task_id IS NOT NULL
  AND EXISTS (SELECT FROM discovery.event_cursors WHERE repair_revision IS NOT NULL)
  AND NOT EXISTS (SELECT FROM discovery.inbox i WHERE i.task_id=submissions.task_id);

ALTER TABLE discovery.event_cursors ADD COLUMN replaying boolean NOT NULL DEFAULT false;

CREATE INDEX inbox_verified_asset_idx ON discovery.inbox
    ((facts#>>'{collection,Result,Repair,Asset}'), result_at DESC)
    WHERE facts#>>'{collection,Result,Repair,Verified}'='true' AND NOT conflicting;
