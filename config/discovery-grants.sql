-- 在 Discovery 库由迁移账号执行。先创建普通 LOGIN 角色 rescratch_discovery。
GRANT USAGE ON SCHEMA discovery TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE ON discovery.scan_ranges, discovery.targets,
    discovery.submissions, discovery.event_cursors, discovery.inbox TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE, DELETE ON discovery.pending_ids TO rescratch_discovery;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA discovery TO rescratch_discovery;

-- 升级共库部署时撤销原授权。独立 Discovery 库无需安装 Scheduler 表。
DO $$
BEGIN
    IF to_regnamespace('scheduler') IS NULL THEN
        RETURN;
    END IF;
    REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA scheduler FROM rescratch_discovery;
    REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA scheduler FROM rescratch_discovery;
    REVOKE ALL PRIVILEGES ON SCHEMA scheduler FROM rescratch_discovery;
    IF has_schema_privilege('rescratch_discovery','scheduler','USAGE, CREATE')
        OR EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='scheduler' AND c.relkind IN ('r','p','v','m','f')
            AND has_any_column_privilege('rescratch_discovery',c.oid,'SELECT, INSERT, UPDATE, REFERENCES')) THEN
        RAISE EXCEPTION 'rescratch_discovery still has scheduler access, check inherited grants';
    END IF;
END $$;
