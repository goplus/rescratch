CREATE TABLE discovery.usage_samples (
    task_id text PRIMARY KEY REFERENCES discovery.submissions(task_id),
    group_name text NOT NULL,
    execution_mode text NOT NULL,
    save_only boolean NOT NULL DEFAULT false,
    objects bigint NOT NULL CHECK (objects > 0),
    band integer,
    concurrency bigint NOT NULL DEFAULT 0 CHECK (concurrency >= 0),
    occurred_at timestamptz NOT NULL,
    applied_at timestamptz NOT NULL,
    download_bytes bigint CHECK (download_bytes >= 0),
    upload_bytes bigint CHECK (upload_bytes >= 0),
    worker_ms bigint CHECK (worker_ms >= 0),
    duration_ms bigint CHECK (duration_ms >= 0),
    succeeded boolean NOT NULL,
    conflicted boolean NOT NULL DEFAULT false
);
CREATE INDEX usage_samples_lookup_idx ON discovery.usage_samples
    (group_name, execution_mode, occurred_at, applied_at)
    WHERE NOT conflicted;

CREATE TABLE discovery.collection_facts (
    task_id text PRIMARY KEY REFERENCES discovery.submissions(task_id),
    group_name text NOT NULL,
    project_id bigint NOT NULL,
    occurred_at timestamptz NOT NULL,
    applied_at timestamptz NOT NULL,
    incremental boolean NOT NULL,
    save_only boolean NOT NULL DEFAULT false,
    extension text,
    reason text,
    round integer NOT NULL DEFAULT 0,
    page bigint NOT NULL DEFAULT 0,
    confirmed bigint NOT NULL DEFAULT 0,
    success_count bigint NOT NULL DEFAULT 0,
    total bigint NOT NULL DEFAULT 0,
    saved bigint NOT NULL DEFAULT 0,
    added bigint NOT NULL DEFAULT 0,
    page_added bigint NOT NULL DEFAULT 0,
    growth bigint NOT NULL DEFAULT 0,
    from_at timestamptz,
    to_at timestamptz,
    succeeded boolean,
    conflicted boolean NOT NULL DEFAULT false
);
CREATE INDEX collection_facts_lookup_idx ON discovery.collection_facts
    (group_name, occurred_at, applied_at, project_id)
    WHERE NOT conflicted;

CREATE TABLE discovery.task_timings (
    timing_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    started_at timestamptz NOT NULL DEFAULT now(),
    stage text NOT NULL,
    group_name text,
    duration_ms bigint NOT NULL CHECK (duration_ms >= 0),
    connection_wait_ms bigint,
    lock_wait_ms bigint,
    lock_hold_ms bigint,
    failed boolean NOT NULL DEFAULT false
);
CREATE INDEX task_timings_lookup_idx ON discovery.task_timings(recorded_at, stage, group_name);

ALTER TABLE discovery.inbox
    ADD COLUMN apply_failures integer NOT NULL DEFAULT 0 CHECK (apply_failures >= 0),
    ADD COLUMN last_apply_error text,
    ADD COLUMN dead_lettered_at timestamptz;

WITH valid AS (
    SELECT DISTINCT ON (s.task_id)
        s.task_id, s.spec, s.estimate, s.actual_usage, s.actual_duration_ms,
        i.result_at, i.processed_at, i.task_status, i.all_resolved, i.conflicting
    FROM discovery.submissions s
    JOIN discovery.inbox i USING (task_id)
    WHERE i.processed_at IS NOT NULL AND i.result_at IS NOT NULL
      AND NOT EXISTS (SELECT 1 FROM discovery.inbox x WHERE x.task_id=s.task_id AND x.conflicting)
      AND (s.outcome IS NULL OR s.outcome <> 'superseded')
      AND s.spec->>'task_type' IN ('scratch.project.metadata.v1', 'scratch.project.archive.v1', 'scratch.comments.page.v1', 'scratch.asset.repair.v1')
    ORDER BY s.task_id, i.result_at, i.event_id
)
INSERT INTO discovery.usage_samples(task_id,group_name,execution_mode,save_only,objects,band,concurrency,occurred_at,applied_at,download_bytes,upload_bytes,worker_ms,duration_ms,succeeded)
SELECT task_id, spec->>'group',
       CASE WHEN spec->>'task_type'='scratch.project.metadata.v1'
            THEN coalesce(estimate#>>'{inputs,Usage,ExecutionMode}', CASE WHEN coalesce((estimate#>>'{inputs,SaveOnly}')::boolean,false) THEN 'save' ELSE 'fetch' END)
            WHEN coalesce((estimate#>>'{inputs,SaveOnly}')::boolean,false) THEN 'save' ELSE 'fetch' END,
       coalesce((estimate#>>'{inputs,SaveOnly}')::boolean,false),
       CASE WHEN spec->>'task_type'='scratch.project.metadata.v1' THEN nullif(nullif(estimate#>>'{inputs,Objects}','')::bigint,0) ELSE 1 END,
       nullif(estimate#>>'{inputs,Follow,Band}','')::int,
       coalesce(nullif(estimate#>>'{inputs,Concurrency}','')::bigint,0),
       result_at, processed_at,
       (actual_usage->>'download_bytes')::bigint, (actual_usage->>'upload_bytes')::bigint,
       (actual_usage->>'worker_ms')::bigint, actual_duration_ms,
       task_status='succeeded' AND coalesce(all_resolved,true)
FROM valid
 WHERE CASE WHEN spec->>'task_type'='scratch.project.metadata.v1' THEN coalesce(nullif(nullif(estimate#>>'{inputs,Objects}','')::bigint,0),0) ELSE 1 END > 0
ON CONFLICT DO NOTHING;

WITH valid AS (
    SELECT DISTINCT ON (s.task_id)
        s.task_id, s.spec, s.estimate, t.project_id, i.result_at, i.processed_at, i.task_status,
        i.facts->'collection' AS fact
    FROM discovery.submissions s
    JOIN discovery.inbox i USING (task_id)
    JOIN discovery.targets t USING (target_id)
    WHERE i.processed_at IS NOT NULL AND i.result_at IS NOT NULL AND i.facts ? 'collection'
      AND NOT EXISTS (SELECT 1 FROM discovery.inbox x WHERE x.task_id=s.task_id AND x.conflicting)
      AND (s.outcome IS NULL OR s.outcome <> 'superseded')
    ORDER BY s.task_id, i.result_at, i.event_id
)
INSERT INTO discovery.collection_facts(task_id,group_name,project_id,occurred_at,applied_at,incremental,save_only,extension,reason,round,page,confirmed,success_count,total,saved,added,page_added,growth,from_at,to_at,succeeded)
SELECT task_id, spec->>'group', project_id, result_at, processed_at,
       coalesce((estimate->'inputs'->>'Incremental')::boolean,false),
       coalesce((estimate->'inputs'->>'SaveOnly')::boolean,false),
       estimate->'inputs'->>'Extension', nullif(estimate->'inputs'->>'Reason',''),
       coalesce((estimate->'inputs'->>'Round')::int,0), coalesce((estimate->'inputs'->>'Page')::bigint,0),
       coalesce((estimate->'inputs'->>'Confirmed')::bigint,0), coalesce((estimate->'inputs'->>'Success')::bigint,0),
       coalesce((estimate->'inputs'->>'Total')::bigint,0), coalesce((estimate->'inputs'->>'Saved')::bigint,0),
       coalesce((fact->>'Added')::bigint,0), coalesce((fact->'Result'->'Comments'->>'Added')::bigint,0),
       coalesce((estimate->'inputs'->>'Growth')::bigint,0),
       nullif(fact->>'From','')::timestamptz, nullif(fact->>'To','')::timestamptz,
       CASE WHEN fact->>'Success' IS NOT NULL THEN task_status='succeeded' AND (fact->>'Success')::boolean END
FROM valid
ON CONFLICT DO NOTHING;
