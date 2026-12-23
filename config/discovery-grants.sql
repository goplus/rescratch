-- 仅在独立的 discovery 测试库执行。先创建普通 LOGIN 角色 rescratch_discovery。
GRANT USAGE ON SCHEMA discovery TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE ON discovery.scan_ranges, discovery.targets,
    discovery.submissions, discovery.event_cursors, discovery.inbox TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE, DELETE ON discovery.pending_ids TO rescratch_discovery;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA discovery TO rescratch_discovery;
