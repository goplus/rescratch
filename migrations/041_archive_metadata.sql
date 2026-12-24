-- 元数据检查只保存观察与指标，不生成源码版本，也不参与源码版本历史。
ALTER TABLE mirror.observations
    DROP CONSTRAINT IF EXISTS observations_result_check,
    ADD CONSTRAINT observations_result_check CHECK (result IN ('ok', 'gone', 'error', 'metadata')),
    DROP CONSTRAINT IF EXISTS observations_collection_status_check,
    ADD CONSTRAINT observations_collection_status_check CHECK (collection_status IN ('complete', 'partial', 'inaccessible', 'failed', 'metadata')),
    DROP CONSTRAINT IF EXISTS observations_metadata_check,
    ADD CONSTRAINT observations_metadata_check CHECK (
        (result = 'metadata') = (collection_status IS NOT DISTINCT FROM 'metadata')
        AND (result <> 'metadata' OR (attributes IS NOT NULL AND metrics IS NOT NULL
             AND version_id IS NULL AND project_blob_id IS NULL AND files_complete IS NULL AND commit_id IS NULL)));

-- 只记录本次保存的计数和输入摘要。重复请求不会把原先的新增条数误报成重复条数。
CREATE TABLE IF NOT EXISTS mirror.comment_page_receipts (
    operation_id uuid PRIMARY KEY,
    project_id bigint NOT NULL REFERENCES mirror.projects,
    request_sha256 char(64) NOT NULL CHECK (request_sha256 ~ '^[0-9a-f]{64}$'),
    added integer NOT NULL CHECK (added >= 0),
    duplicate integer NOT NULL CHECK (duplicate >= 0),
    skipped integer NOT NULL CHECK (skipped >= 0),
    saved_at timestamptz NOT NULL DEFAULT now(),
    CHECK (added + duplicate + skipped <= 40)
);
