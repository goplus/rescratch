CREATE SCHEMA discovery;

-- JSON 边界只接受可由 Go int64 无损保存的非负整数。
CREATE FUNCTION discovery.is_count(value jsonb) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE WHEN jsonb_typeof(value) = 'number' THEN
        value::text::numeric BETWEEN 0 AND 9223372036854775807
        AND trunc(value::text::numeric) = value::text::numeric
    ELSE false END
$$;

CREATE FUNCTION discovery.valid_usage(value jsonb, complete boolean) RETURNS boolean
LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE WHEN jsonb_typeof(value) = 'object' THEN
        (NOT complete OR value ?& ARRAY['http_requests', 'download_bytes', 'upload_bytes', 'worker_ms'])
        AND NOT EXISTS (
            SELECT 1 FROM jsonb_each(value) AS item(key, amount)
            WHERE key NOT IN ('http_requests', 'download_bytes', 'upload_bytes', 'worker_ms')
                OR NOT discovery.is_count(amount)
        )
    ELSE false END
$$;

CREATE TABLE discovery.scan_ranges (
    range_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    low_id bigint NOT NULL CHECK (low_id > 0),
    -- int8range 将闭区间规范化为左闭右开，最大端点须能加一。
    high_id bigint NOT NULL CHECK (high_id >= low_id AND high_id < 9223372036854775807),
    next_id bigint NOT NULL CHECK (next_id BETWEEN low_id - 1 AND high_id),
    CONSTRAINT scan_ranges_no_overlap EXCLUDE USING gist (int8range(low_id, high_id, '[]') WITH &&)
);
CREATE INDEX scan_ranges_available_idx ON discovery.scan_ranges(high_id DESC) WHERE next_id >= low_id;

CREATE TABLE discovery.targets (
    target_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id bigint NOT NULL CHECK (project_id > 0),
    task_type text NOT NULL CHECK (task_type IN (
        'scratch.project.metadata.v1', 'scratch.project.archive.v1',
        'scratch.comments.page.v1', 'scratch.asset.repair.v1'
    )),
    item_key text NOT NULL,
    generation bigint NOT NULL DEFAULT 0 CHECK (generation >= 0),
    status text NOT NULL CHECK (status IN ('active', 'ungraded', 'done', 'blocked')),
    heat smallint CHECK (heat BETWEEN 1 AND 5),
    heat_source jsonb CHECK (jsonb_typeof(heat_source) = 'object'),
    heat_updated_at timestamptz,
    observed_ref text CHECK (observed_ref <> ''),
    applied_ref text CHECK (applied_ref <> ''),
    observed_modified_at timestamptz,
    applied_version_id text CHECK (applied_version_id ~ '^[0-9a-f]{64}$'),
    checkpoint jsonb CHECK (jsonb_typeof(checkpoint) = 'object'),
    last_observed_at timestamptz,
    retry_round integer NOT NULL DEFAULT 0 CHECK (retry_round >= 0),
    recovery_ref text CHECK (recovery_ref <> ''),
    last_success_at timestamptz,
    next_check_at timestamptz,
    CONSTRAINT targets_identity UNIQUE (project_id, task_type, item_key),
    CONSTRAINT targets_item_key CHECK (CASE task_type
        WHEN 'scratch.project.metadata.v1' THEN item_key = ''
        WHEN 'scratch.project.archive.v1' THEN item_key = 'check' OR item_key ~ '^sha256:[0-9a-f]{64}$'
        WHEN 'scratch.comments.page.v1' THEN item_key = 'roots'
        ELSE item_key <> '' END),
    CONSTRAINT targets_metadata_fields CHECK (task_type = 'scratch.project.metadata.v1' OR (
        heat IS NULL AND heat_source IS NULL AND heat_updated_at IS NULL
        AND observed_ref IS NULL AND applied_ref IS NULL AND status <> 'ungraded'
    )),
    CONSTRAINT targets_archive_fields CHECK (task_type = 'scratch.project.archive.v1' OR (
        observed_modified_at IS NULL AND applied_version_id IS NULL
    )),
    CONSTRAINT targets_checkpoint_type CHECK (task_type <> 'scratch.project.metadata.v1' OR checkpoint IS NULL)
);
CREATE INDEX targets_due_idx ON discovery.targets(next_check_at, project_id)
    WHERE status IN ('active', 'ungraded', 'blocked') AND next_check_at IS NOT NULL;

CREATE TABLE discovery.submissions (
    work_key text PRIMARY KEY CHECK (work_key <> ''),
    task_id text UNIQUE CHECK (task_id <> ''),
    range_id bigint REFERENCES discovery.scan_ranges(range_id),
    target_id bigint REFERENCES discovery.targets(target_id),
    generation bigint CHECK (generation > 0),
    outcome text CHECK (outcome IN ('saved', 'unchanged', 'inaccessible', 'unknown', 'save_failed', 'rejected', 'superseded')),
    spec jsonb NOT NULL,
    estimate jsonb NOT NULL CHECK (jsonb_typeof(estimate) = 'object'),
    actual_usage jsonb CHECK (discovery.valid_usage(actual_usage, false)),
    actual_duration_ms bigint CHECK (actual_duration_ms >= 0),
    created_at timestamptz NOT NULL DEFAULT now(),
    applied_at timestamptz,
    rejection_reason text CHECK (rejection_reason <> ''),
    retry_at timestamptz,
    CONSTRAINT submissions_generation CHECK ((target_id IS NULL) = (generation IS NULL)),
    CONSTRAINT submissions_target_generation UNIQUE (target_id, generation),
    CONSTRAINT submissions_batch_outcome CHECK (target_id IS NOT NULL OR outcome IS NULL),
    CONSTRAINT submissions_rejection CHECK (rejection_reason IS NULL OR (
        task_id IS NULL AND applied_at IS NOT NULL AND (target_id IS NULL OR outcome IS NOT DISTINCT FROM 'rejected')
    )),
    CONSTRAINT submissions_rejected_outcome CHECK (outcome IS DISTINCT FROM 'rejected' OR rejection_reason IS NOT NULL),
    CONSTRAINT submissions_applied CHECK (applied_at IS NULL OR task_id IS NOT NULL OR rejection_reason IS NOT NULL),
    CONSTRAINT submissions_target_result CHECK (target_id IS NULL OR (
        (applied_at IS NULL OR outcome IS NOT NULL)
        AND (outcome IS NULL OR outcome = 'rejected' OR task_id IS NOT NULL)
        AND (outcome IS NULL OR outcome = 'superseded' OR applied_at IS NOT NULL)
    )),
    CONSTRAINT submissions_retry CHECK (retry_at IS NULL OR (task_id IS NULL AND applied_at IS NULL)),
    CONSTRAINT submissions_spec CHECK ((
        jsonb_typeof(spec) = 'object'
        AND jsonb_typeof(spec->'work_key') = 'string' AND spec->>'work_key' = work_key
        AND jsonb_typeof(spec->'submitter') = 'string' AND spec->>'submitter' <> ''
        AND jsonb_typeof(spec->'task_type') = 'string'
        AND jsonb_typeof(spec->'group') = 'string'
        AND CASE spec->>'task_type'
            WHEN 'scratch.project.metadata.v1' THEN spec->>'group' IN ('scratch-discovery', 'scratch-refresh', 'scratch-rescan')
            WHEN 'scratch.project.archive.v1' THEN spec->>'group' = 'scratch-archive'
            WHEN 'scratch.comments.page.v1' THEN spec->>'group' = 'scratch-comments'
            WHEN 'scratch.asset.repair.v1' THEN spec->>'group' = 'scratch-repair'
            ELSE false END
        AND jsonb_typeof(spec->'payload') = 'object'
        AND discovery.is_count(spec->'expected_value')
        AND discovery.valid_usage(spec->'estimated_usage', true)
        AND (NOT spec ? 'estimated_duration_ms' OR (discovery.is_count(spec->'estimated_duration_ms') AND spec->'estimated_duration_ms' <> '0'::jsonb))
        AND jsonb_typeof(spec->'eligible_at') = 'string' AND spec->>'eligible_at' <> ''
    ) IS TRUE)
);
CREATE INDEX submissions_unapplied_idx ON discovery.submissions(created_at) WHERE applied_at IS NULL;
CREATE UNIQUE INDEX submissions_waiting_group_idx
    ON discovery.submissions((spec->>'submitter'), (spec->>'group'))
    WHERE task_id IS NULL AND applied_at IS NULL;
CREATE UNIQUE INDEX submissions_open_target_idx ON discovery.submissions(target_id)
    WHERE target_id IS NOT NULL AND outcome IS NULL;

CREATE FUNCTION discovery.check_submission_target() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE target discovery.targets%ROWTYPE;
BEGIN
    IF NEW.target_id IS NULL THEN RETURN NEW; END IF;
    SELECT * INTO target FROM discovery.targets WHERE target_id = NEW.target_id FOR SHARE;
    -- 不存在的目标交给外键检查。
    IF NOT FOUND THEN RETURN NEW; END IF;
    IF NEW.generation IS DISTINCT FROM target.generation
        OR NEW.spec->>'task_type' IS DISTINCT FROM target.task_type
        OR (
            target.task_type = 'scratch.project.metadata.v1'
                AND NEW.spec->'payload'->'project_ids' IS DISTINCT FROM jsonb_build_array(target.project_id)
            OR target.task_type <> 'scratch.project.metadata.v1'
                AND NEW.spec->'payload'->'project_id' IS DISTINCT FROM to_jsonb(target.project_id)
        )
        OR (
            target.task_type = 'scratch.comments.page.v1'
                AND NEW.spec->'payload'->>'stream' IS DISTINCT FROM target.item_key
            OR target.task_type = 'scratch.project.archive.v1'
                AND CASE WHEN target.item_key = 'check'
                    THEN coalesce(NEW.spec->'payload'->>'version_key', '') NOT LIKE 'obs:_%'
                    ELSE NEW.spec->'payload'->>'version_key' IS DISTINCT FROM substring(target.item_key FROM 8) END
        ) THEN
        RAISE EXCEPTION 'submission does not match target' USING ERRCODE = '23514', CONSTRAINT = 'submissions_target_match';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER submissions_target_check BEFORE INSERT ON discovery.submissions
    FOR EACH ROW EXECUTE FUNCTION discovery.check_submission_target();

CREATE FUNCTION discovery.protect_submission() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.work_key, NEW.spec, NEW.estimate, NEW.range_id, NEW.target_id, NEW.generation, NEW.created_at)
        IS DISTINCT FROM ROW(OLD.work_key, OLD.spec, OLD.estimate, OLD.range_id, OLD.target_id, OLD.generation, OLD.created_at) THEN
        RAISE EXCEPTION 'submission snapshot is immutable' USING ERRCODE = '23514', CONSTRAINT = 'submissions_immutable';
    END IF;
    IF OLD.task_id IS NOT NULL AND NEW.task_id IS DISTINCT FROM OLD.task_id THEN
        RAISE EXCEPTION 'task binding is immutable' USING ERRCODE = '23514', CONSTRAINT = 'submissions_task_binding';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER submissions_protect BEFORE UPDATE ON discovery.submissions
    FOR EACH ROW EXECUTE FUNCTION discovery.protect_submission();

CREATE TABLE discovery.pending_ids (
    set_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    origin_key text NOT NULL REFERENCES discovery.submissions(work_key),
    reason text NOT NULL CHECK (reason IN ('rejected', 'inaccessible', 'unknown', 'save_failed')),
    members int8multirange NOT NULL,
    inaccessible_since timestamptz,
    last_inaccessible_at timestamptz,
    rescan_round integer NOT NULL DEFAULT 0 CHECK (rescan_round >= 0),
    retry_round integer NOT NULL DEFAULT 0 CHECK (retry_round >= 0),
    next_check_at timestamptz,
    last_failure_key text REFERENCES discovery.submissions(work_key),
    claimed_by text REFERENCES discovery.submissions(work_key),
    CONSTRAINT pending_ids_members CHECK (
        NOT isempty(members) AND NOT lower_inf(range_merge(members)) AND NOT upper_inf(range_merge(members))
        AND lower(range_merge(members)) > 0
    ),
    CONSTRAINT pending_ids_inaccessible_times CHECK (
        (inaccessible_since IS NULL) = (last_inaccessible_at IS NULL)
        AND inaccessible_since <= last_inaccessible_at
    ),
    CONSTRAINT pending_ids_inaccessible_reason CHECK (reason <> 'inaccessible' OR inaccessible_since IS NOT NULL),
    CONSTRAINT pending_ids_rescan_history CHECK (rescan_round = 0 OR inaccessible_since IS NOT NULL),
    CONSTRAINT pending_ids_no_overlap EXCLUDE USING gist (members WITH &&)
);
CREATE INDEX pending_ids_due_idx ON discovery.pending_ids(reason, next_check_at)
    WHERE claimed_by IS NULL AND next_check_at IS NOT NULL;

CREATE TABLE discovery.inbox (
    event_id text PRIMARY KEY CHECK (event_id <> ''),
    -- 事件可能先于受理响应到达，此处有意不设外键。
    task_id text NOT NULL CHECK (task_id <> ''),
    result_ref text CHECK (result_ref <> ''),
    task_status text NOT NULL CHECK (task_status IN ('succeeded', 'failed', 'cancelled', 'expired')),
    facts jsonb NOT NULL CHECK (jsonb_typeof(facts) = 'object'),
    received_at timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz,
    CONSTRAINT inbox_success_result CHECK (task_status <> 'succeeded' OR result_ref IS NOT NULL),
    CONSTRAINT inbox_facts_version CHECK ((discovery.is_count(facts->'version') AND facts->'version' <> '0'::jsonb) IS TRUE),
    CONSTRAINT inbox_actual_usage CHECK (NOT facts ? 'actual_usage' OR discovery.valid_usage(facts->'actual_usage', false)),
    CONSTRAINT inbox_actual_duration CHECK (NOT facts ? 'actual_duration_ms' OR facts->'actual_duration_ms' = 'null'::jsonb
        OR discovery.is_count(facts->'actual_duration_ms'))
);
CREATE INDEX inbox_unprocessed_idx ON discovery.inbox(task_id) WHERE processed_at IS NULL;

CREATE TABLE discovery.event_cursors (
    subscription_id text PRIMARY KEY CHECK (subscription_id <> ''),
    next_cursor text,
    revision bigint NOT NULL DEFAULT 0 CHECK (revision >= 0)
);
