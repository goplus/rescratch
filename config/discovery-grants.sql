-- 仅在独立的 discovery 测试库执行。先创建普通 LOGIN 角色 rescratch_discovery。
GRANT USAGE ON SCHEMA discovery TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE ON discovery.scan_ranges, discovery.targets,
    discovery.submissions, discovery.event_cursors, discovery.inbox TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE, DELETE ON discovery.pending_ids TO rescratch_discovery;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA discovery TO rescratch_discovery;

-- 同库 Core 初始化、队列容量行锁、任务提交与事件订阅。
GRANT USAGE ON SCHEMA scheduler TO rescratch_discovery;
GRANT SELECT, INSERT ON scheduler.scheduler_state, scheduler.scheduling_groups,
    scheduler.resource_pools, scheduler.tasks, scheduler.events TO rescratch_discovery;
GRANT UPDATE (scope_id) ON scheduler.scheduler_state TO rescratch_discovery;
GRANT UPDATE (queue_capacity) ON scheduler.scheduling_groups TO rescratch_discovery;
