-- 由迁移账号执行。服务使用各自的普通 LOGIN 账号，表所有权保留给迁移账号。
-- 独立的发现侧模拟库只使用 config/discovery-grants.sql，不依赖这里的三个服务账号。
GRANT USAGE ON SCHEMA sync TO rescratch_sync;
GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA sync TO rescratch_sync;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA sync TO rescratch_sync;

GRANT USAGE ON SCHEMA archive TO rescratch_git, rescratch_web;
GRANT SELECT, INSERT, UPDATE ON archive.projects TO rescratch_git;
GRANT SELECT ON archive.projects TO rescratch_web;
GRANT SELECT, INSERT ON archive.project_versions TO rescratch_git;
GRANT SELECT ON archive.project_versions TO rescratch_web;
GRANT USAGE ON SCHEMA mirror TO rescratch_git;
GRANT SELECT, INSERT, UPDATE, DELETE ON
    mirror.projects, mirror.assets, mirror.project_versions, mirror.project_version_assets,
    mirror.observations, mirror.version_history, mirror.project_attribute_history,
    mirror.project_metric_history, mirror.raw_metadata_snapshots, mirror.catalog_publication_operations,
    mirror.repositories, mirror.repository_commits, mirror.commit_file_paths, mirror.repository_objects, mirror.blobs,
    mirror.blob_digests, mirror.direct_uploads TO rescratch_git;
GRANT SELECT, INSERT, UPDATE ON mirror.users TO rescratch_git;
REVOKE SELECT ON mirror.root_comments FROM rescratch_git;
GRANT SELECT, INSERT ON mirror.comments, mirror.comment_page_receipts TO rescratch_git;
GRANT USAGE ON ALL SEQUENCES IN SCHEMA mirror TO rescratch_git;

-- Web 通过 archive HTTP 下载字节，通过 Sync HTTP 查询轮次。
REVOKE USAGE ON SCHEMA mirror FROM rescratch_web;
REVOKE SELECT ON
    mirror.projects, mirror.assets, mirror.project_versions, mirror.project_version_assets,
    mirror.observations, mirror.version_history, mirror.project_attribute_history,
    mirror.project_metric_history, mirror.raw_metadata_snapshots,
    mirror.repository_commits, mirror.commit_file_paths, mirror.repository_objects, mirror.blobs,
    mirror.users, mirror.root_comments FROM rescratch_web;
REVOKE SELECT (project_id, receipt_json, published_at, observation_id, source_run_id)
    ON mirror.catalog_publication_operations FROM rescratch_web;

-- 已有库可能给 PUBLIC 或账号继承的角色授权。部署时发现越权应回滚整份授权。
DO $$
DECLARE
    unexpected record;
BEGIN
    SELECT r.rolname, n.nspname, c.relname INTO unexpected
    FROM pg_roles r CROSS JOIN pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE r.rolname IN ('rescratch_sync', 'rescratch_git')
        AND n.nspname IN ('sync', 'mirror') AND c.relkind IN ('r', 'v')
        AND ((r.rolname = 'rescratch_sync' AND n.nspname = 'mirror')
            OR (r.rolname = 'rescratch_git' AND (n.nspname = 'sync' OR c.relkind = 'v')))
        AND (has_table_privilege(r.oid, c.oid, 'SELECT, INSERT, UPDATE, DELETE, TRUNCATE')
            OR has_any_column_privilege(r.oid, c.oid, 'SELECT, INSERT, UPDATE'))
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'unexpected access for % on %.%; check existing grants', unexpected.rolname, unexpected.nspname, unexpected.relname;
    END IF;
    SELECT n.nspname, c.relname INTO unexpected
    FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
    WHERE n.nspname IN ('archive', 'mirror', 'sync') AND c.relkind IN ('r', 'p', 'v', 'm', 'f')
      AND (has_table_privilege('rescratch_web', c.oid, 'INSERT, UPDATE, DELETE, TRUNCATE, REFERENCES, TRIGGER')
        OR has_any_column_privilege('rescratch_web', c.oid, 'INSERT, UPDATE, REFERENCES')
        OR ((n.nspname <> 'archive' OR c.relname NOT IN ('projects','project_versions'))
          AND has_any_column_privilege('rescratch_web', c.oid, 'SELECT')))
    LIMIT 1;
    IF FOUND THEN
        RAISE EXCEPTION 'unexpected access for rescratch_web on %.%; check existing grants', unexpected.nspname, unexpected.relname;
    END IF;
END $$;
