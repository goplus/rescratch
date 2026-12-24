-- 仅在独立的 discovery 测试库执行。先创建普通 LOGIN 角色 rescratch_discovery。
GRANT USAGE ON SCHEMA discovery TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE ON discovery.scan_ranges, discovery.targets,
    discovery.submissions, discovery.event_cursors, discovery.inbox TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE, DELETE ON discovery.pending_ids TO rescratch_discovery;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA discovery TO rescratch_discovery;

-- Core 管理账号单独发布配置。撤销旧版 Discovery 初始化时所用的权限。
GRANT USAGE ON SCHEMA scheduler TO rescratch_discovery;
REVOKE INSERT ON scheduler.scheduler_state, scheduler.scheduling_groups,
    scheduler.resource_pools FROM rescratch_discovery;
REVOKE UPDATE (scope_id) ON scheduler.scheduler_state FROM rescratch_discovery;
REVOKE SELECT ON scheduler.scheduler_state, scheduler.resource_pools FROM rescratch_discovery;
REVOKE SELECT ON scheduler.scheduling_groups FROM rescratch_discovery;
REVOKE UPDATE (queue_capacity) ON scheduler.scheduling_groups FROM rescratch_discovery;
GRANT SELECT (id, task_type, queue_capacity, enabled) ON scheduler.scheduling_groups TO rescratch_discovery;
GRANT SELECT (id, revision, default_usage, default_duration_ms, allow_zero_cost)
    ON scheduler.task_types TO rescratch_discovery;
GRANT SELECT, INSERT ON scheduler.tasks, scheduler.events TO rescratch_discovery;
-- PostgreSQL 对带队列上限的组执行 FOR NO KEY UPDATE 需要一列的 UPDATE 权限。
GRANT UPDATE (updated_at) ON scheduler.scheduling_groups TO rescratch_discovery;
