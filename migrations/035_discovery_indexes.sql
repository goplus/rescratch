-- 029 已分配给元数据复访。此迁移只依赖 027、028，已装 028 的库也需执行。
CREATE INDEX inbox_processed_task_idx ON discovery.inbox(task_id, received_at, event_id)
    WHERE processed_at IS NOT NULL;
CREATE INDEX submissions_range_start_idx ON discovery.submissions(range_id, ((spec->'payload'->>'start_id')::bigint))
    WHERE range_id IS NOT NULL;
