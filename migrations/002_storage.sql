CREATE TABLE mirror.repositories (
    repo_id text PRIMARY KEY,
    main_commit_id text
);

CREATE TABLE mirror.repository_objects (
    repo_id text NOT NULL REFERENCES mirror.repositories,
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    blob_id bigint NOT NULL REFERENCES mirror.blobs,
    PRIMARY KEY (repo_id, sha256)
);

CREATE TABLE mirror.repository_commits (
    repo_id text NOT NULL REFERENCES mirror.repositories,
    commit_id text NOT NULL,
    operation_id text NOT NULL,
    mode text NOT NULL CHECK (mode IN ('main', 'detached')),
    parent_commit_id text,
    tree_digest text NOT NULL CHECK (tree_digest ~ '^[0-9a-f]{64}$'),
    files jsonb NOT NULL CHECK (jsonb_typeof(files) = 'array'),
    PRIMARY KEY (repo_id, commit_id),
    UNIQUE (repo_id, operation_id), -- 重试按仓库和操作 ID 找回原提交。
    FOREIGN KEY (repo_id, parent_commit_id) REFERENCES mirror.repository_commits
);

ALTER TABLE mirror.repositories ADD FOREIGN KEY (repo_id, main_commit_id) REFERENCES mirror.repository_commits;

-- 兼容缺少摘要列的旧库，空摘要由回填命令在核验对象后补齐。
ALTER TABLE mirror.assets ADD COLUMN IF NOT EXISTS content_sha256 char(64);

DO $$
DECLARE
    kind_column smallint;
    legacy_check record;
BEGIN
    -- 在检查和替换约束之间禁止并发修改表结构。
    LOCK TABLE mirror.blobs IN ACCESS EXCLUSIVE MODE;
    SELECT attnum INTO STRICT kind_column
        FROM pg_attribute
        WHERE attrelid = 'mirror.blobs'::regclass AND attname = 'blob_kind';

    FOR legacy_check IN
        SELECT conname, conkey
        FROM pg_constraint
        WHERE conrelid = 'mirror.blobs'::regclass AND contype = 'c'
            AND (kind_column = ANY(conkey) OR conname = 'blobs_blob_kind_check')
    LOOP
        IF legacy_check.conname <> 'blobs_blob_kind_check'
            OR legacy_check.conkey IS DISTINCT FROM ARRAY[kind_column] THEN
            RAISE EXCEPTION 'unexpected CHECK constraint % on mirror.blobs', legacy_check.conname
                USING HINT = 'Inspect the constraint. If it is the legacy blob_kind check, rename it to blobs_blob_kind_check before retrying.';
        END IF;
        ALTER TABLE mirror.blobs DROP CONSTRAINT blobs_blob_kind_check;
    END LOOP;

    ALTER TABLE mirror.blobs ADD CONSTRAINT blobs_blob_kind_check
        CHECK (blob_kind IN ('project', 'asset', 'thumbnail', 'raw_metadata', 'repository'));
END;
$$;

CREATE INDEX IF NOT EXISTS observations_project_version_ok_idx
    ON mirror.observations (project_id, version_id, observed_at DESC, observation_id DESC)
    INCLUDE (upstream_modified_at)
    WHERE result = 'ok';
