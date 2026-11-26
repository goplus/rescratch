-- PostgreSQL 16 reference schema for design review. Run once in an empty database.
BEGIN;
CREATE SCHEMA mirror;
SET LOCAL search_path = mirror, public;
CREATE DOMAIN sha256 AS text CHECK (VALUE ~ '^[a-f0-9]{64}$');
CREATE DOMAIN md5_hex AS text CHECK (VALUE ~ '^[a-f0-9]{32}$');
CREATE DOMAIN md5ext AS text CHECK (VALUE ~ '^[a-f0-9]{32}[.][a-z0-9]{1,16}$');

-- Operations: the instance identity changes on every process start.
CREATE TABLE worker_instances (
    instance_id uuid PRIMARY KEY, machine_id text NOT NULL, role text NOT NULL
        CHECK (role IN ('scheduler','discover','data_calc')),
    build_id text NOT NULL, started_at timestamptz NOT NULL, heartbeat_at timestamptz NOT NULL,
    slots integer NOT NULL CHECK (slots >= 0), draining boolean NOT NULL DEFAULT false
);
CREATE INDEX worker_machine ON worker_instances(machine_id,role,heartbeat_at DESC);
CREATE TABLE policies (
    policy_version text PRIMARY KEY, parameters jsonb NOT NULL, effective_from timestamptz NOT NULL
);
CREATE TABLE crawl_lanes (
    lane text PRIMARY KEY, enabled boolean NOT NULL, daily_budget bigint CHECK (daily_budget >= 0),
    share_weight integer NOT NULL CHECK (share_weight > 0), priority integer NOT NULL
);
CREATE TABLE runs (
    run_id uuid PRIMARY KEY, kind text NOT NULL CHECK (kind IN ('manifest','live','baseline','control','validation')),
    policy_version text NOT NULL REFERENCES policies, started_at timestamptz NOT NULL, cutoff_at timestamptz,
    manifest_sha256 sha256, expected_count integer CHECK(expected_count>0), seed text,
    CHECK (cutoff_at IS NULL OR cutoff_at >= started_at),
    CHECK (kind <> 'manifest' OR (manifest_sha256 IS NOT NULL AND expected_count IS NOT NULL AND cutoff_at IS NOT NULL))
);
CREATE TABLE scan_ranges (
    round_id uuid PRIMARY KEY, lane text NOT NULL REFERENCES crawl_lanes, run_id uuid REFERENCES runs,
    lo bigint NOT NULL CHECK (lo>0), hi bigint NOT NULL CHECK (hi>=lo), round_no integer NOT NULL CHECK(round_no>=0),
    due_at timestamptz NOT NULL, next_allocate bigint NOT NULL, next_contiguous bigint NOT NULL,
    finished_at timestamptz, UNIQUE(lane,lo,hi,round_no),
    CHECK (lo<=next_contiguous AND next_contiguous<=next_allocate AND next_allocate<=hi+1),
    CHECK (finished_at IS NULL OR next_contiguous=hi+1)
);
CREATE TABLE crawl_state (
    project_id bigint PRIMARY KEY CHECK(project_id>0), next_check timestamptz, last_checked timestamptz,
    last_observation_id uuid, last_content_check timestamptz, force_content_by timestamptz, priority integer NOT NULL DEFAULT 0,
    fail_count integer NOT NULL DEFAULT 0 CHECK(fail_count>=0), policy_version text REFERENCES policies
);
CREATE INDEX schedule_due ON crawl_state(next_check,project_id) WHERE next_check IS NOT NULL;

-- A project may have pending successors. Only one task may own its execution slot.
CREATE TABLE crawl_tasks (
    task_id uuid PRIMARY KEY, kind text NOT NULL CHECK(kind IN ('project','asset_repair','probe_range')),
    project_id bigint REFERENCES crawl_state, repair_version sha256, round_id uuid REFERENCES scan_ranges,
    slice_lo bigint, slice_hi bigint, lane text NOT NULL REFERENCES crawl_lanes,
    policy_version text NOT NULL REFERENCES policies, spec jsonb NOT NULL, due_at timestamptz NOT NULL,
    ready_at timestamptz NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    state text NOT NULL CHECK(state IN ('pending_fetch','fetching','pending_process','processing','completed','failed')),
    owns_slot boolean NOT NULL DEFAULT false, frozen_at timestamptz,
    lease_epoch bigint NOT NULL DEFAULT 0 CHECK(lease_epoch>=0), owner_id uuid REFERENCES worker_instances,
    lease_until timestamptz, fetch_attempts integer NOT NULL DEFAULT 0 CHECK(fetch_attempts>=0),
    process_attempts integer NOT NULL DEFAULT 0 CHECK(process_attempts>=0), reserved_bytes bigint NOT NULL DEFAULT 0 CHECK(reserved_bytes>=0),
    finished_at timestamptz, outcome text CHECK(outcome IN ('complete','partial','unavailable','failed','repaired','probed')),
    error_code text, UNIQUE(task_id,project_id), UNIQUE(task_id,round_id),
    CHECK ((kind='probe_range')=(project_id IS NULL)),
    CHECK ((kind='probe_range')=(round_id IS NOT NULL)),
    CHECK ((kind='probe_range')=(slice_lo IS NOT NULL) AND (kind='probe_range')=(slice_hi IS NOT NULL)),
    CHECK (slice_lo>0 AND slice_hi>=slice_lo), CHECK ((kind='asset_repair')=(repair_version IS NOT NULL)),
    CHECK ((owner_id IS NOT NULL)=(state IN ('fetching','processing')) AND (owner_id IS NULL)=(lease_until IS NULL)),
    CHECK (state NOT IN ('fetching','pending_process','processing') OR frozen_at IS NOT NULL),
    CHECK (owns_slot=(project_id IS NOT NULL AND frozen_at IS NOT NULL AND state NOT IN ('completed','failed'))),
    CHECK ((state IN ('completed','failed'))=(finished_at IS NOT NULL) AND (finished_at IS NULL)=(outcome IS NULL)),
    CHECK (state<>'failed' OR outcome='failed'), CHECK(outcome IS DISTINCT FROM 'failed' OR error_code IS NOT NULL)
);
CREATE UNIQUE INDEX one_owner_per_project ON crawl_tasks(project_id) WHERE owns_slot;
CREATE INDEX ready_tasks ON crawl_tasks(lane,ready_at,task_id) WHERE state IN ('pending_fetch','pending_process');
CREATE INDEX expired_tasks ON crawl_tasks(lease_until) WHERE owner_id IS NOT NULL;
-- The scheduler chooses the lane and admits capacity before claiming project work.
-- Lock the project first, skip occupied or locked projects, then recheck the task.
CREATE FUNCTION claim_project_fetch(p_owner uuid, p_lane text, p_lease interval)
RETURNS uuid LANGUAGE plpgsql SET search_path = mirror, pg_temp AS $$
DECLARE
    candidate uuid;
    claimed uuid;
    eligible NO SCROLL CURSOR FOR
        SELECT t.task_id
        FROM crawl_tasks t JOIN crawl_state c USING(project_id)
        WHERE t.lane=p_lane AND t.state='pending_fetch' AND t.ready_at<=statement_timestamp()
          AND NOT EXISTS (SELECT FROM crawl_tasks b WHERE b.project_id=t.project_id
                          AND b.owns_slot AND b.task_id<>t.task_id)
        ORDER BY t.due_at,t.task_id
        FOR UPDATE OF c SKIP LOCKED;
BEGIN
    IF p_lease IS NULL OR p_lease <= interval '0' THEN
        RAISE EXCEPTION 'invalid lease duration';
    END IF;
    -- Fetch one row at a time so one worker never pre-locks the next worker's project.
    OPEN eligible;
    LOOP
        FETCH eligible INTO candidate;
        EXIT WHEN NOT FOUND;
        UPDATE crawl_tasks t
        SET state='fetching', owns_slot=true, frozen_at=coalesce(t.frozen_at,clock_timestamp()),
            lease_epoch=t.lease_epoch+1, owner_id=p_owner, lease_until=clock_timestamp()+p_lease,
            fetch_attempts=t.fetch_attempts+1
        WHERE t.task_id=candidate AND t.state='pending_fetch' AND t.ready_at<=clock_timestamp()
          AND NOT EXISTS (SELECT FROM crawl_tasks b WHERE b.project_id=t.project_id
                          AND b.owns_slot AND b.task_id<>t.task_id)
        RETURNING t.task_id INTO claimed;
        EXIT WHEN FOUND;
    END LOOP;
    CLOSE eligible;
    RETURN claimed;
END;
$$;

CREATE TABLE task_intents (
    intent_id uuid PRIMARY KEY, task_id uuid NOT NULL REFERENCES crawl_tasks, digest sha256 NOT NULL,
    run_id uuid REFERENCES runs, round_id uuid REFERENCES scan_ranges, lane text NOT NULL REFERENCES crawl_lanes,
    reason text NOT NULL, due_at timestamptz NOT NULL, force_content boolean NOT NULL, target jsonb NOT NULL,
    project_id bigint GENERATED ALWAYS AS ((target->>'project_id')::bigint) STORED,
    parent_task_id uuid REFERENCES crawl_tasks, UNIQUE(run_id,intent_id,project_id),
    CONSTRAINT intent_project_task FOREIGN KEY(task_id,project_id) REFERENCES crawl_tasks(task_id,project_id)
);
CREATE INDEX intent_membership ON task_intents(task_id,run_id,round_id);
CREATE TABLE run_samples (
    run_id uuid NOT NULL REFERENCES runs, project_id bigint NOT NULL CHECK(project_id>0),
    scheduled_at timestamptz NOT NULL, stratum text NOT NULL, intent_id uuid,
    PRIMARY KEY(run_id,project_id,scheduled_at), UNIQUE(intent_id),
    CONSTRAINT sample_project_intent FOREIGN KEY(run_id,intent_id,project_id)
        REFERENCES task_intents(run_id,intent_id,project_id)
);
CREATE TABLE fetch_results (
    task_id uuid PRIMARY KEY REFERENCES crawl_tasks, accepted_epoch bigint NOT NULL,
    digest sha256 NOT NULL, schema_version integer NOT NULL, payload jsonb NOT NULL,
    accepted_at timestamptz NOT NULL, size_bytes bigint NOT NULL CHECK(size_bytes>=0)
);
CREATE TABLE scan_segments (
    round_id uuid NOT NULL REFERENCES scan_ranges, task_id uuid NOT NULL, lo bigint NOT NULL, hi bigint NOT NULL,
    state text NOT NULL CHECK(state IN ('covered','hole')), hits bigint NOT NULL CHECK(hits>=0 AND hits<=hi-lo+1),
    PRIMARY KEY(round_id,task_id,lo), FOREIGN KEY(task_id,round_id) REFERENCES crawl_tasks(task_id,round_id),
    CHECK(lo>0 AND hi>=lo), CHECK(state<>'hole' OR hits=0)
);
CREATE TABLE discovery_runs (
    discovery_id uuid PRIMARY KEY, run_id uuid REFERENCES runs, source text NOT NULL, params jsonb NOT NULL,
    started_at timestamptz NOT NULL, finished_at timestamptz, status text NOT NULL, error_code text
);
CREATE TABLE project_discoveries (
    discovery_id uuid NOT NULL REFERENCES discovery_runs, project_id bigint NOT NULL CHECK(project_id>0),
    source_rank integer, seen_at timestamptz NOT NULL, intent_id uuid REFERENCES task_intents,
    PRIMARY KEY(discovery_id,project_id)
);

-- Durable bytes and their provenance. Physical object key equals digest.
CREATE TABLE blobs (
    digest sha256 PRIMARY KEY, byte_size bigint NOT NULL CHECK(byte_size>=0),
    state text NOT NULL CHECK(state IN ('stored','lost')), verified_at timestamptz NOT NULL
);
CREATE TABLE assets (
    md5 md5_hex PRIMARY KEY, byte_size bigint CHECK(byte_size>=0), content_type text,
    state text NOT NULL CHECK(state IN ('pending','stored','missing','bad_hash','lost','error')),
    verified_at timestamptz, checked_at timestamptz, retry_count integer NOT NULL DEFAULT 0 CHECK(retry_count>=0),
    reason_code text, CHECK(state<>'stored' OR (byte_size IS NOT NULL AND verified_at IS NOT NULL))
);
CREATE TABLE projects (
    project_id bigint PRIMARY KEY CHECK(project_id>0), first_seen_at timestamptz NOT NULL
);
CREATE TABLE project_versions (
    project_id bigint NOT NULL REFERENCES projects, version_id sha256 NOT NULL REFERENCES blobs,
    format text NOT NULL CHECK(format IN ('sb3-json','sb2-json','sb2-zip','scratch1','unknown')),
    refs_state text NOT NULL CHECK(refs_state IN ('parsed','embedded','unknown')), first_seen_at timestamptz NOT NULL,
    PRIMARY KEY(project_id,version_id), CHECK(format<>'unknown' OR refs_state='unknown')
);
CREATE TABLE project_version_assets (
    project_id bigint NOT NULL, version_id sha256 NOT NULL, name md5ext NOT NULL,
    asset_md5 md5_hex GENERATED ALWAYS AS (left(name,32)) STORED REFERENCES assets,
    PRIMARY KEY(project_id,version_id,name), FOREIGN KEY(project_id,version_id) REFERENCES project_versions
);
CREATE INDEX asset_references ON project_version_assets(asset_md5);
CREATE TABLE project_version_asset_uses (
    project_id bigint NOT NULL, version_id sha256 NOT NULL, reference text NOT NULL,
    name md5ext NOT NULL, PRIMARY KEY(project_id,version_id,reference),
    FOREIGN KEY(project_id,version_id,name) REFERENCES project_version_assets
);
ALTER TABLE crawl_tasks ADD FOREIGN KEY(project_id,repair_version) REFERENCES project_versions;

CREATE TABLE metadata_snapshots (
    project_id bigint NOT NULL REFERENCES projects, digest sha256 NOT NULL, body jsonb NOT NULL,
    PRIMARY KEY(project_id,digest),
    CHECK(jsonb_typeof(body)='object' AND NOT(body ?| ARRAY['stats','project_token']))
);
CREATE TABLE attribute_snapshots (
    project_id bigint NOT NULL REFERENCES projects, digest sha256 NOT NULL, author_username text, title text,
    description text, instructions text, created_at timestamptz, shared_at timestamptz,
    remix_parent_id bigint, remix_root_id bigint, thumbnail_sha256 sha256 REFERENCES blobs,
    PRIMARY KEY(project_id,digest)
);
CREATE TABLE observations (
    observation_id uuid PRIMARY KEY, project_id bigint NOT NULL CHECK(project_id>0),
    observed_at timestamptz NOT NULL, completed_at timestamptz NOT NULL, ingested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    lane text NOT NULL REFERENCES crawl_lanes, input_digest sha256 NOT NULL, base_observation_id uuid,
    result text NOT NULL CHECK(result IN ('ok','gone','error')),
    file_state text CHECK(file_state IN ('fetched','reused','failed','not_requested')), version_id sha256,
    modified timestamptz, meta_digest sha256, attr_digest sha256,
    views bigint, loves bigint, favorites bigint, remixes bigint, comments bigint, error_code text,
    UNIQUE(project_id,observed_at), UNIQUE(project_id,observation_id),
    FOREIGN KEY(project_id,version_id) REFERENCES project_versions,
    FOREIGN KEY(project_id,base_observation_id) REFERENCES observations(project_id,observation_id),
    FOREIGN KEY(project_id,meta_digest) REFERENCES metadata_snapshots,
    FOREIGN KEY(project_id,attr_digest) REFERENCES attribute_snapshots,
    CHECK(completed_at>=observed_at), CHECK((result='ok')=(file_state IS NOT NULL)),
    CHECK((result='ok')=(meta_digest IS NOT NULL) AND (result='ok')=(attr_digest IS NOT NULL)),
    CHECK(coalesce(file_state IN ('fetched','reused'),false)=(version_id IS NOT NULL)),
    CHECK((result<>'error' AND file_state IS DISTINCT FROM 'failed') OR error_code IS NOT NULL),
    CHECK(result='ok' OR num_nonnulls(views,loves,favorites,remixes,comments)=0),
    CHECK(least(views,loves,favorites,remixes,comments)>=0)
);
ALTER TABLE crawl_state ADD FOREIGN KEY(project_id,last_observation_id) REFERENCES observations(project_id,observation_id);
CREATE INDEX observations_by_version ON observations(project_id,observed_at DESC) WHERE version_id IS NOT NULL;
CREATE INDEX last_fetched ON observations(project_id,version_id,observed_at DESC) WHERE file_state='fetched';
CREATE TABLE processing_receipts (
    task_id uuid PRIMARY KEY REFERENCES crawl_tasks, project_id bigint NOT NULL,
    accepted_digest sha256 NOT NULL, observation_id uuid UNIQUE, committed_at timestamptz NOT NULL,
    quality text NOT NULL CHECK(quality IN ('complete','partial','unknown','not_applicable','failed')),
    facts jsonb NOT NULL, FOREIGN KEY(task_id,project_id) REFERENCES crawl_tasks(task_id,project_id),
    FOREIGN KEY(project_id,observation_id) REFERENCES observations(project_id,observation_id),
    CHECK(observation_id IS NULL OR observation_id=task_id)
);
-- Both functions run in the caller's ONE transaction, including observation,
-- receipt, optional version/feed writes and next schedule. Any error rolls it back.
CREATE FUNCTION require_project_processing(p_task uuid, p_project bigint, p_owner uuid,
                                          p_epoch bigint, p_base uuid)
RETURNS void LANGUAGE plpgsql SET search_path = mirror, pg_temp AS $$
DECLARE
    current_base uuid;
BEGIN
    SELECT last_observation_id INTO STRICT current_base FROM crawl_state
    WHERE project_id=p_project FOR UPDATE;
    PERFORM 1 FROM crawl_tasks WHERE task_id=p_task AND project_id=p_project AND kind='project'
        AND state='processing' AND owner_id=p_owner AND lease_epoch=p_epoch
        AND lease_until>clock_timestamp() FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'PROCESS_LEASE_INVALID';
    END IF;
    IF current_base IS DISTINCT FROM p_base THEN
        RAISE EXCEPTION 'BASE_OBSERVATION_CONFLICT';
    END IF;
END;
$$;

CREATE FUNCTION settle_project_observation(p_task uuid, p_project bigint, p_owner uuid,
                                          p_epoch bigint, p_base uuid, p_outcome text, p_error text)
RETURNS void LANGUAGE plpgsql SET search_path = mirror, pg_temp AS $$
BEGIN
    -- Reject expiry during preparation as well as stale calls to settlement.
    PERFORM require_project_processing(p_task,p_project,p_owner,p_epoch,p_base);
    PERFORM 1 FROM processing_receipts r
        JOIN observations o USING(project_id,observation_id)
        JOIN fetch_results f ON f.task_id=r.task_id AND f.digest=r.accepted_digest
        WHERE r.task_id=p_task AND r.project_id=p_project AND r.observation_id=p_task
          AND o.base_observation_id IS NOT DISTINCT FROM p_base;
    IF NOT FOUND THEN
        RAISE EXCEPTION 'PROCESS_RECEIPT_MISMATCH';
    END IF;
    UPDATE crawl_state SET last_observation_id=p_task WHERE project_id=p_project;
    UPDATE crawl_tasks SET state='completed', owns_slot=false, owner_id=NULL, lease_until=NULL,
        finished_at=clock_timestamp(), outcome=p_outcome, error_code=p_error
        WHERE task_id=p_task AND lease_until>clock_timestamp();
    IF NOT FOUND THEN
        RAISE EXCEPTION 'PROCESS_LEASE_INVALID';
    END IF;
END;
$$;

CREATE TABLE feed_clock (
    singleton boolean PRIMARY KEY CHECK(singleton), last_seq bigint NOT NULL CHECK(last_seq>=0)
);
INSERT INTO feed_clock VALUES(true,0);
CREATE TABLE change_feed (
    seq bigint PRIMARY KEY CHECK(seq>0), project_id bigint NOT NULL, version_id sha256 NOT NULL,
    kind text NOT NULL CHECK(kind IN ('version.added','history.corrected')),
    observed_at timestamptz NOT NULL, ingested_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    FOREIGN KEY(project_id,version_id) REFERENCES project_versions
);
CREATE VIEW version_history AS
SELECT project_id,observed_at,observation_id,version_id,previous_version_id FROM (
    SELECT o.*,lag(version_id) OVER (PARTITION BY project_id ORDER BY observed_at) AS previous_version_id
    FROM observations o WHERE version_id IS NOT NULL
) changes WHERE version_id IS DISTINCT FROM previous_version_id;
CREATE VIEW current_versions AS
SELECT DISTINCT ON (project_id) project_id,version_id,observed_at,observation_id
FROM observations WHERE version_id IS NOT NULL ORDER BY project_id,observed_at DESC;
CREATE VIEW verified_watermarks AS
SELECT v.project_id,v.version_id,f.modified AS verified_modified FROM current_versions v
JOIN blobs b ON b.digest=v.version_id AND b.state='stored'
JOIN LATERAL (SELECT o.modified FROM observations o WHERE o.project_id=v.project_id
    AND o.version_id=v.version_id AND o.file_state='fetched' ORDER BY o.observed_at DESC LIMIT 1) f ON true;
CREATE VIEW version_completeness AS
SELECT v.project_id,v.version_id,count(a.md5) AS asset_count,
    count(a.md5) FILTER(WHERE a.state<>'stored') AS missing_asset_count,
    (b.state='stored' AND v.refs_state IN ('parsed','embedded')
    AND count(a.md5) FILTER(WHERE a.state<>'stored')=0) AS complete
FROM project_versions v JOIN blobs b ON b.digest=v.version_id
LEFT JOIN project_version_assets r USING(project_id,version_id) LEFT JOIN assets a ON a.md5=r.asset_md5
GROUP BY v.project_id,v.version_id,b.state,v.refs_state;
CREATE VIEW attribute_history AS
WITH samples AS (SELECT project_id,observed_at,attr_digest,
    lag(attr_digest) OVER(PARTITION BY project_id ORDER BY observed_at) AS prev FROM observations WHERE result='ok')
SELECT project_id,attr_digest,observed_at AS valid_from,
    lead(observed_at) OVER(PARTITION BY project_id ORDER BY observed_at) AS valid_to
FROM samples WHERE attr_digest IS DISTINCT FROM prev;
CREATE VIEW metric_history AS
WITH samples AS (SELECT project_id,observed_at,ARRAY[views,loves,favorites,remixes,comments] AS counts
    FROM observations WHERE result='ok'), points AS (
    SELECT *,lag(counts) OVER(PARTITION BY project_id ORDER BY observed_at) AS prev FROM samples)
SELECT project_id,counts,observed_at AS valid_from,lead(observed_at) OVER(PARTITION BY project_id ORDER BY observed_at) AS valid_to
FROM points WHERE counts IS DISTINCT FROM prev;
CREATE VIEW status_history AS
WITH samples AS (SELECT project_id,observed_at,result,lag(result) OVER(PARTITION BY project_id ORDER BY observed_at) AS prev
    FROM observations WHERE result IN ('ok','gone'))
SELECT project_id,result,observed_at AS valid_from,lead(observed_at) OVER(PARTITION BY project_id ORDER BY observed_at) AS valid_to
FROM samples WHERE result IS DISTINCT FROM prev;

-- All senders share the same budget rows. A permit is distinct from a reported HTTP attempt.
CREATE TABLE rate_budgets (
    scope text PRIMARY KEY, target_rps numeric NOT NULL CHECK(target_rps>0),
    effective_rps numeric NOT NULL CHECK(effective_rps>=0 AND effective_rps<=target_rps),
    capacity numeric NOT NULL CHECK(capacity>=1), tokens numeric NOT NULL CHECK(tokens>=0 AND tokens<=capacity),
    refilled_at timestamptz NOT NULL, cooldown_until timestamptz
);
CREATE TABLE lane_days (
    lane text NOT NULL REFERENCES crawl_lanes, utc_day date NOT NULL, granted bigint NOT NULL CHECK(granted>=0),
    allowance bigint NOT NULL CHECK(allowance>=0), PRIMARY KEY(lane,utc_day), CHECK(granted<=allowance)
);
CREATE TABLE request_attempts (
    request_id uuid PRIMARY KEY, task_id uuid REFERENCES crawl_tasks, lease_epoch bigint, owner_id uuid REFERENCES worker_instances,
    run_id uuid REFERENCES runs, lane text NOT NULL REFERENCES crawl_lanes, endpoint text NOT NULL, host_scope text NOT NULL,
    egress_scope text, target_ref text NOT NULL, retry_no integer NOT NULL DEFAULT 0 CHECK(retry_no>=0),
    granted_at timestamptz NOT NULL, expires_at timestamptz NOT NULL, sent_at timestamptz, finished_at timestamptz,
    http_status smallint CHECK(http_status BETWEEN 100 AND 599), first_byte_ms integer CHECK(first_byte_ms>=0),
    duration_ms integer CHECK(duration_ms>=0), bytes_received bigint CHECK(bytes_received>=0),
    cache_status text, error_code text, CHECK(expires_at>granted_at),
    CHECK((task_id IS NULL)=(lease_epoch IS NULL)), CHECK(task_id IS NOT NULL OR run_id IS NOT NULL)
);
CREATE INDEX request_time ON request_attempts(lane,endpoint,granted_at);
CREATE TABLE latency_baselines (
    run_id uuid NOT NULL REFERENCES runs, utc_hour smallint NOT NULL CHECK(utc_hour BETWEEN 0 AND 23),
    endpoint text NOT NULL, status_group text NOT NULL, cache_group text NOT NULL, measure text NOT NULL CHECK(measure IN ('first_byte','total')),
    sample_count bigint NOT NULL CHECK(sample_count>0), p50_ms numeric NOT NULL, p95_ms numeric NOT NULL,
    error_rate numeric NOT NULL CHECK(error_rate BETWEEN 0 AND 1), PRIMARY KEY(run_id,utc_hour,endpoint,status_group,cache_group,measure),
    CHECK(p50_ms>=0 AND p95_ms>=p50_ms)
);
CREATE TABLE rate_events (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, happened_at timestamptz NOT NULL,
    scope text NOT NULL REFERENCES rate_budgets, action text NOT NULL, reason text NOT NULL,
    request_id uuid REFERENCES request_attempts, baseline_run_id uuid REFERENCES runs, new_rps numeric NOT NULL CHECK(new_rps>=0)
);

-- Exports freeze the requested revision and its resolved version at acceptance.
CREATE TABLE export_jobs (
    export_id uuid PRIMARY KEY, caller_scope text NOT NULL, client_token text NOT NULL, request_digest sha256 NOT NULL,
    format text NOT NULL CHECK(format IN ('expanded','sb3','raw')), allow_incomplete boolean NOT NULL,
    state text NOT NULL CHECK(state IN ('queued','running','succeeded','failed','expired')),
    created_at timestamptz NOT NULL, finished_at timestamptz, expires_at timestamptz,
    artifact_key text, byte_size bigint CHECK(byte_size>=0), error_code text, UNIQUE(caller_scope,client_token)
);
CREATE TABLE export_items (
    export_id uuid NOT NULL REFERENCES export_jobs, position integer NOT NULL CHECK(position>=0), revision text NOT NULL,
    project_id bigint NOT NULL, version_id sha256 NOT NULL, state text NOT NULL, missing_names md5ext[], error_code text,
    PRIMARY KEY(export_id,position), FOREIGN KEY(project_id,version_id) REFERENCES project_versions
);
COMMIT;
