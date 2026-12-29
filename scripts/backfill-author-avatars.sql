INSERT INTO discovery.targets (project_id, task_type, item_key, status, next_check_at, last_observed_at, checkpoint)
SELECT DISTINCT ON (p.author_user_id)
    p.project_id, 'scratch.asset.collect.v2', 'avatar:' || p.author_user_id, 'active', now(), o.observed_at,
    jsonb_build_object('Avatar', jsonb_build_object(
        'ProjectID', p.project_id, 'UserID', p.author_user_id, 'Username', p.author_username))
FROM mirror.projects p
JOIN LATERAL (
    SELECT attributes, observed_at FROM mirror.observations
    WHERE project_id = p.project_id AND attributes IS NOT NULL
    ORDER BY observed_at DESC, observation_id DESC LIMIT 1
) o ON o.attributes #>> '{author,avatarAvailable}' = 'true'
    AND o.attributes #>> '{author,id}' = p.author_user_id::text
WHERE p.status = 'active' AND p.author_user_id > 0 AND btrim(p.author_username) <> ''
    AND NOT EXISTS (
        SELECT 1 FROM mirror.users u
        JOIN mirror.blobs b ON b.blob_id = u.avatar_blob_id
        JOIN mirror.repository_objects r ON r.blob_id = b.blob_id
        WHERE u.user_id = p.author_user_id AND b.blob_kind IN ('avatar', 'repository')
            AND b.verification_status = 'verified' AND b.byte_size BETWEEN 1 AND 2097152
    )
ORDER BY p.author_user_id, o.observed_at DESC, p.project_id
ON CONFLICT DO NOTHING;
