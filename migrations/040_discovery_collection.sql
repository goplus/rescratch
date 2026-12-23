-- 领取时按时间窗口和任务组筛选，结算评论时只回看当前目标。
CREATE INDEX inbox_collection_result_idx ON discovery.inbox(result_at, task_id)
    WHERE facts ? 'collection';
CREATE INDEX submissions_collection_group_idx ON discovery.submissions((spec->>'group'), task_id)
    WHERE outcome <> 'superseded';
CREATE INDEX submissions_collection_target_idx ON discovery.submissions(target_id, task_id)
    WHERE outcome <> 'superseded';
CREATE INDEX targets_repair_owner_idx ON discovery.targets((checkpoint->>'Asset'), target_id)
    WHERE task_type = 'scratch.asset.repair.v1' AND status <> 'done';
CREATE INDEX targets_repair_version_idx ON discovery.targets(project_id, (checkpoint->>'Version'))
    WHERE task_type = 'scratch.asset.repair.v1';
