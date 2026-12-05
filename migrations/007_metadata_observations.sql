-- Multiple observations can share an upstream timestamp.
ALTER TABLE mirror.raw_metadata_snapshots DROP CONSTRAINT raw_metadata_snapshots_pkey,
    ADD PRIMARY KEY (project_id, observed_at, source_observation_id);

-- Restore publication observations skipped by the earlier timestamp/hash deduplication.
INSERT INTO mirror.raw_metadata_snapshots(project_id,observed_at,blob_id,metadata_hash,source_observation_id)
SELECT o.project_id,o.observed_at,b.blob_id,coalesce(b.storage_sha256,r.sha256),o.observation_id
FROM mirror.observations o JOIN mirror.blobs b ON b.blob_id=o.metadata_blob_id
LEFT JOIN LATERAL (SELECT sha256 FROM mirror.repository_objects
    WHERE blob_id=b.blob_id AND repo_id=coalesce(o.repo_id,'scratch-' || o.project_id)
    ORDER BY sha256 LIMIT 1) r ON b.storage_sha256 IS NULL
WHERE o.publisher_id IS NOT NULL
ON CONFLICT (source_observation_id) DO NOTHING;
