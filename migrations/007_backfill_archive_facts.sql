-- 第一次紧随 006 执行。切换旧写入方时可重跑，补齐过渡期间的观察。
UPDATE mirror.observations o
SET collection_status = r.status, missing_assets = r.missing_assets,
    files_complete = CASE WHEN o.result = 'ok' THEN r.missing_asset_count = 0 END
FROM sync.collection_run_results r
WHERE o.publisher_id IS NULL AND o.collection_status IS NULL
    AND o.run_id = r.run_id AND o.project_id = r.project_id
    AND r.status IN ('complete', 'partial', 'inaccessible', 'failed');

UPDATE mirror.observations o
SET attributes = jsonb_build_object('title', a.title, 'description', a.description, 'instructions', a.instructions),
    thumbnail_blob_id = a.thumbnail_blob_id
FROM mirror.project_attribute_history a
WHERE o.publisher_id IS NULL AND o.attributes IS NULL AND o.project_id = a.project_id
    AND o.observed_at >= a.valid_from AND (a.valid_to IS NULL OR o.observed_at < a.valid_to);

UPDATE mirror.observations o
SET metrics = jsonb_build_object('views', m.views, 'loves', m.loves, 'favorites', m.favorites,
                                 'remixes', m.remixes, 'comments', m.comments)
FROM mirror.project_metric_history m
WHERE o.publisher_id IS NULL AND o.metrics IS NULL AND o.project_id = m.project_id
    AND o.observed_at >= m.valid_from AND (m.valid_to IS NULL OR o.observed_at < m.valid_to);

INSERT INTO mirror.blob_digests (blob_id, algorithm, digest, verified_at)
SELECT blob_id, 'md5', content_hash, last_verified_at FROM mirror.blobs
WHERE hash_algorithm = 'md5' AND verification_status = 'verified'
    AND last_verified_at IS NOT NULL AND content_hash ~ '^[0-9a-f]{32}$'
ON CONFLICT (blob_id, algorithm) DO NOTHING;
