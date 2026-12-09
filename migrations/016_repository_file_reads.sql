-- 暂停归档写入并执行 rescratch-backfill 后，以同一事务应用整个迁移。
DO $$
BEGIN
    LOCK TABLE mirror.projects, mirror.project_versions, mirror.observations, mirror.project_attribute_history,
        mirror.raw_metadata_snapshots, mirror.repository_objects IN SHARE ROW EXCLUSIVE MODE;
    IF EXISTS (
        SELECT 1 FROM mirror.project_versions WHERE repo_id IS NULL OR commit_id IS NULL
    ) THEN
        RAISE EXCEPTION 'versions without repository snapshots: run rescratch-backfill first';
    END IF;
    IF EXISTS (
        SELECT 1 FROM (
            SELECT project_id, thumbnail_blob_id AS id FROM mirror.observations WHERE thumbnail_blob_id IS NOT NULL
            UNION SELECT project_id, metadata_blob_id FROM mirror.observations WHERE metadata_blob_id IS NOT NULL
            UNION SELECT project_id, thumbnail_blob_id FROM mirror.project_attribute_history WHERE thumbnail_blob_id IS NOT NULL
            UNION SELECT project_id, blob_id FROM mirror.raw_metadata_snapshots
        ) a JOIN mirror.projects p USING (project_id)
        WHERE NOT EXISTS (
            SELECT 1 FROM mirror.repository_objects r WHERE r.repo_id = coalesce(p.repo_id, 'scratch-' || p.project_id) AND r.blob_id = a.id
        )
    ) THEN
        RAISE EXCEPTION 'attachments without a mapping in their project repository: run rescratch-backfill first';
    END IF;
END $$;

ALTER TABLE mirror.project_versions
    ALTER COLUMN repo_id SET NOT NULL,
    ALTER COLUMN commit_id SET NOT NULL;
