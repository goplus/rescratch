-- 迁移账号执行。两个运行账号仅持有本服务表的数据权限。
CREATE SCHEMA sync;

ALTER TABLE mirror.crawl_state DROP CONSTRAINT crawl_state_project_id_fkey;
ALTER TABLE mirror.collection_run_results DROP CONSTRAINT collection_run_results_observation_id_fkey;
ALTER TABLE mirror.observations
    DROP CONSTRAINT observations_run_id_fkey,
    DROP CONSTRAINT observations_run_id_project_id_key,
    ALTER COLUMN run_id DROP NOT NULL,
    ALTER COLUMN request_count DROP NOT NULL, ALTER COLUMN request_count DROP DEFAULT,
    ALTER COLUMN response_bytes DROP NOT NULL, ALTER COLUMN response_bytes DROP DEFAULT,
    ADD COLUMN publisher_id text,
    ADD COLUMN publication_id text,
    ADD CHECK ((publisher_id IS NULL) = (publication_id IS NULL)),
    ADD UNIQUE (publisher_id, publication_id),
    ADD COLUMN collection_status text CHECK (collection_status IN ('complete', 'partial', 'inaccessible', 'failed')),
    ADD COLUMN observed_complete boolean GENERATED ALWAYS AS (collection_status = 'complete') STORED,
    ADD COLUMN files_complete boolean,
    ADD COLUMN missing_assets jsonb CHECK (jsonb_typeof(missing_assets) = 'array'),
    ADD COLUMN attributes jsonb CHECK (jsonb_typeof(attributes) = 'object'),
    ADD COLUMN metrics jsonb CHECK (jsonb_typeof(metrics) = 'object'),
    ADD COLUMN thumbnail_blob_id bigint REFERENCES mirror.blobs;
-- 旧版写入方继续按轮次去重；新发布方以自身身份和发布 ID 去重。
CREATE UNIQUE INDEX observations_legacy_run_project_idx ON mirror.observations (run_id, project_id)
    WHERE publisher_id IS NULL AND run_id IS NOT NULL;

ALTER TABLE mirror.collection_runs SET SCHEMA sync;
ALTER TABLE mirror.collection_run_results SET SCHEMA sync;
ALTER TABLE mirror.request_attempts SET SCHEMA sync;
ALTER TABLE mirror.crawl_state SET SCHEMA sync;
ALTER TABLE mirror.sync_commit_plans SET SCHEMA sync;
ALTER TABLE mirror.pending_source_retries SET SCHEMA sync;

-- 在增加新列前固定旧视图的列清单。表级和列级授权在下方复制。
CREATE VIEW mirror.collection_runs AS SELECT * FROM sync.collection_runs;
CREATE VIEW mirror.collection_run_results AS SELECT * FROM sync.collection_run_results;
CREATE VIEW mirror.request_attempts AS SELECT * FROM sync.request_attempts;
CREATE VIEW mirror.crawl_state AS SELECT * FROM sync.crawl_state;
CREATE VIEW mirror.sync_commit_plans AS SELECT * FROM sync.sync_commit_plans;
CREATE VIEW mirror.pending_source_retries AS SELECT * FROM sync.pending_source_retries;

-- 升级期间旧服务继续通过原表名访问。复制原来的表级和列级数据权限，
-- 视图使用所有者访问底表，让旧账号只读某一列时仍可沿用这项授权。
DO $$
DECLARE
    item record;
    grantee_sql text;
BEGIN
    -- 新视图可能继承当前部署的默认授权；以原表的实际授权为准。
    FOR item IN
        SELECT DISTINCT v.relname, a.grantee
        FROM pg_class v JOIN pg_class t ON t.relname = v.relname AND t.relnamespace = 'sync'::regnamespace
        CROSS JOIN LATERAL aclexplode(v.relacl) a
        WHERE v.relnamespace = 'mirror'::regnamespace AND v.relkind = 'v' AND a.grantee <> v.relowner
    LOOP
        grantee_sql := CASE WHEN item.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(item.grantee)) END;
        EXECUTE format('REVOKE ALL ON mirror.%I FROM %s', item.relname, grantee_sql);
    END LOOP;

    FOR item IN
        SELECT t.relname, a.grantee, a.privilege_type, a.is_grantable, a.column_name
        FROM pg_class t CROSS JOIN LATERAL (
            SELECT p.*, NULL::name AS column_name FROM aclexplode(coalesce(t.relacl, acldefault('r', t.relowner))) p
            UNION ALL
            SELECT p.*, c.attname FROM pg_attribute c CROSS JOIN LATERAL aclexplode(c.attacl) p
            WHERE c.attrelid = t.oid AND c.attnum > 0 AND NOT c.attisdropped
        ) a
        WHERE t.relnamespace = 'sync'::regnamespace AND t.relkind = 'r'
          AND a.privilege_type IN ('SELECT','INSERT','UPDATE','DELETE')
    LOOP
        grantee_sql := CASE WHEN item.grantee = 0 THEN 'PUBLIC' ELSE quote_ident(pg_get_userbyid(item.grantee)) END;
        EXECUTE format('GRANT %s%s ON mirror.%I TO %s%s', item.privilege_type,
            CASE WHEN item.column_name IS NULL THEN '' ELSE format(' (%I)', item.column_name) END,
            item.relname, grantee_sql, CASE WHEN item.is_grantable THEN ' WITH GRANT OPTION' ELSE '' END);
    END LOOP;
END $$;

ALTER TABLE sync.collection_runs
    ALTER COLUMN config_sha256 DROP NOT NULL,
    ADD COLUMN requested_by text,
    ADD COLUMN client_request_id text,
    ADD COLUMN request_sha256 text CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),
    ADD UNIQUE (requested_by, client_request_id);
ALTER TABLE sync.collection_run_results
    ADD COLUMN repo_id text,
    ADD COLUMN commit_id text,
    ADD COLUMN publication_id text,
    ADD COLUMN phase text CHECK (phase IN ('checking', 'downloading', 'uploading', 'publishing'));
ALTER TABLE sync.sync_commit_plans
    ADD COLUMN publication_id text,
    ADD COLUMN request_sha256 text CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),
    ADD COLUMN phase text CHECK (phase IN ('checking', 'downloading', 'uploading', 'publishing')),
    ADD COLUMN receipt_json jsonb CHECK (jsonb_typeof(receipt_json) = 'object');

CREATE TABLE mirror.catalog_publication_operations (
    publisher_id text NOT NULL,
    publication_id text NOT NULL,
    project_id bigint NOT NULL CHECK (project_id > 0),
    request_sha256 text NOT NULL CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),
    source_run_id uuid,
    source_task_id text,
    observation_id bigint REFERENCES mirror.observations,
    receipt_json jsonb NOT NULL CHECK (jsonb_typeof(receipt_json) = 'object'),
    published_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (publisher_id, publication_id)
);
CREATE INDEX catalog_publication_project_time_idx ON mirror.catalog_publication_operations (project_id, published_at DESC);

CREATE TABLE mirror.blob_digests (
    blob_id bigint NOT NULL REFERENCES mirror.blobs,
    algorithm text NOT NULL CHECK (algorithm = 'md5'),
    digest text NOT NULL CHECK (digest ~ '^[0-9a-f]{32}$'),
    verified_at timestamptz NOT NULL,
    PRIMARY KEY (blob_id, algorithm)
);
CREATE INDEX blob_digests_lookup ON mirror.blob_digests (algorithm, digest);
