-- 按素材定位仓库，按仓库和摘要顺序读取首个可复用引用。
CREATE INDEX IF NOT EXISTS repository_objects_reuse_idx
    ON mirror.repository_objects (blob_id, repo_id, sha256);
