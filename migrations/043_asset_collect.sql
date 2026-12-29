DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM discovery.submissions
               WHERE spec->>'task_type' = 'scratch.asset.repair.v1' AND applied_at IS NULL) THEN
        RAISE EXCEPTION 'drain outstanding scratch.asset.repair.v1 submissions before upgrading';
    END IF;
END $$;

ALTER TABLE discovery.targets DROP CONSTRAINT targets_task_type_check;
UPDATE discovery.targets SET task_type = 'scratch.asset.collect.v2' WHERE task_type = 'scratch.asset.repair.v1';
ALTER TABLE discovery.targets ADD CONSTRAINT targets_task_type_check CHECK (task_type IN (
    'scratch.project.metadata.v1', 'scratch.project.archive.v1',
    'scratch.comments.page.v1', 'scratch.asset.collect.v2'
));
CREATE UNIQUE INDEX targets_avatar_user_idx ON discovery.targets(item_key)
    WHERE item_key LIKE 'avatar:%' AND task_type = 'scratch.asset.collect.v2';

DROP INDEX discovery.targets_repair_owner_idx, discovery.targets_repair_version_idx;
CREATE INDEX targets_repair_owner_idx ON discovery.targets((checkpoint->>'Asset'), target_id)
    WHERE task_type = 'scratch.asset.collect.v2' AND status <> 'done' AND checkpoint ? 'Asset';
CREATE INDEX targets_repair_version_idx ON discovery.targets(project_id, (checkpoint->>'Version'))
    WHERE task_type = 'scratch.asset.collect.v2' AND checkpoint ? 'Version';

ALTER TABLE discovery.submissions DROP CONSTRAINT submissions_spec;
ALTER TABLE discovery.submissions ADD CONSTRAINT submissions_spec CHECK ((
        jsonb_typeof(spec) = 'object'
        AND jsonb_typeof(spec->'work_key') = 'string' AND spec->>'work_key' = work_key
        AND jsonb_typeof(spec->'submitter') = 'string' AND spec->>'submitter' <> ''
        AND jsonb_typeof(spec->'task_type') = 'string'
        AND jsonb_typeof(spec->'group') = 'string'
        AND CASE spec->>'task_type'
            WHEN 'scratch.project.metadata.v1' THEN spec->>'group' IN ('scratch-discovery', 'scratch-refresh', 'scratch-rescan')
            WHEN 'scratch.project.archive.v1' THEN spec->>'group' = 'scratch-archive'
            WHEN 'scratch.comments.page.v1' THEN spec->>'group' = 'scratch-comments'
            WHEN 'scratch.asset.collect.v2' THEN spec->>'group' = 'scratch-repair'
            WHEN 'scratch.asset.repair.v1' THEN spec->>'group' = 'scratch-repair'
            ELSE false END
        AND jsonb_typeof(spec->'payload') = 'object'
        AND discovery.is_count(spec->'expected_value')
        AND discovery.valid_usage(spec->'estimated_usage', true)
        AND (NOT spec ? 'estimated_duration_ms' OR (discovery.is_count(spec->'estimated_duration_ms') AND spec->'estimated_duration_ms' <> '0'::jsonb))
        AND jsonb_typeof(spec->'eligible_at') = 'string' AND spec->>'eligible_at' <> ''
    ) IS TRUE);
