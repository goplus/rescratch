-- 在 Discovery 库由迁移账号执行。先创建普通 LOGIN 角色 rescratch_discovery。
GRANT USAGE ON SCHEMA discovery TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE ON discovery.scan_ranges, discovery.targets,
    discovery.submissions, discovery.dispatch_batches, discovery.event_cursors, discovery.inbox,
    discovery.usage_samples, discovery.collection_facts, discovery.task_timings TO rescratch_discovery;
GRANT DELETE ON discovery.dispatch_batches, discovery.task_timings TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE, DELETE ON discovery.pending_ids, discovery.project_state, discovery.heat_ranks TO rescratch_discovery;
GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON discovery.estimate_changes TO rescratch_discovery;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA discovery TO rescratch_discovery;

-- 升级共库部署时撤销原授权。独立 Discovery 库无需安装 Scheduler 表。
DO $$
BEGIN
    IF to_regnamespace('scheduler') IS NULL THEN
        RETURN;
    END IF;
    REVOKE ALL PRIVILEGES ON ALL TABLES IN SCHEMA scheduler FROM rescratch_discovery;
    -- REVOKE TABLE does not remove column grants left by older deployments.
    REVOKE SELECT (id, name, weight, billing_resource, fairness_window_ms,
        max_concurrency, queue_capacity, aging_after_ms, fairness_settled_usage,
        fairness_reserved_usage, fairness_window_started_at, enabled, created_at,
        updated_at), INSERT (id, name, weight, billing_resource, fairness_window_ms,
        max_concurrency, queue_capacity, aging_after_ms, fairness_settled_usage,
        fairness_reserved_usage, fairness_window_started_at, enabled, created_at,
        updated_at), UPDATE (id, name, weight, billing_resource, fairness_window_ms,
        max_concurrency, queue_capacity, aging_after_ms, fairness_settled_usage,
        fairness_reserved_usage, fairness_window_started_at, enabled, created_at,
        updated_at), REFERENCES (id, name, weight, billing_resource, fairness_window_ms,
        max_concurrency, queue_capacity, aging_after_ms, fairness_settled_usage,
        fairness_reserved_usage, fairness_window_started_at, enabled, created_at,
        updated_at) ON scheduler.scheduling_groups FROM rescratch_discovery;
    REVOKE SELECT (id, revision, default_duration_ms, default_usage, resource_pool_ids,
        allow_zero_cost), INSERT (id, revision, default_duration_ms, default_usage,
        resource_pool_ids, allow_zero_cost), UPDATE (id, revision, default_duration_ms,
        default_usage, resource_pool_ids, allow_zero_cost), REFERENCES (id, revision,
        default_duration_ms, default_usage, resource_pool_ids, allow_zero_cost)
        ON scheduler.task_types FROM rescratch_discovery;
    REVOKE ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA scheduler FROM rescratch_discovery;
    REVOKE ALL PRIVILEGES ON SCHEMA scheduler FROM rescratch_discovery;
    IF has_schema_privilege('rescratch_discovery','scheduler','USAGE, CREATE')
        OR EXISTS (SELECT FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='scheduler' AND c.relkind IN ('r','p','v','m','f')
            AND has_any_column_privilege('rescratch_discovery',c.oid,'SELECT, INSERT, UPDATE, REFERENCES')) THEN
        RAISE EXCEPTION 'rescratch_discovery still has scheduler access, check inherited grants';
    END IF;
END $$;
