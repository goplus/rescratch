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
    growth bigint NOT NULL DEFAULT 0,
    from_at timestamptz,
    to_at timestamptz,
    succeeded boolean,
    conflicted boolean NOT NULL DEFAULT false
);
CREATE INDEX collection_facts_lookup_idx ON discovery.collection_facts
    (group_name, occurred_at, applied_at, project_id)
    WHERE NOT conflicted;

GRANT SELECT, INSERT, UPDATE, DELETE ON discovery.usage_samples, discovery.collection_facts TO rescratch_discovery;

CREATE TABLE discovery.task_timings (
    timing_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    stage text NOT NULL,
    group_name text,
    duration_ms bigint NOT NULL CHECK (duration_ms >= 0),
    connection_wait_ms bigint,
    lock_wait_ms bigint,
    lock_hold_ms bigint,
    failed boolean NOT NULL DEFAULT false
);
CREATE INDEX task_timings_lookup_idx ON discovery.task_timings(recorded_at, stage, group_name);
GRANT SELECT, INSERT, UPDATE, DELETE ON discovery.task_timings TO rescratch_discovery;
GRANT USAGE ON SEQUENCE discovery.task_timings_timing_id_seq TO rescratch_discovery;

INSERT INTO discovery.usage_samples(task_id,group_name,execution_mode,objects,band,concurrency,occurred_at,applied_at,download_bytes,upload_bytes,worker_ms,duration_ms,succeeded)
SELECT s.task_id, s.spec->>'group', coalesce(s.estimate#>>'{inputs,Usage,ExecutionMode}', CASE WHEN coalesce((s.estimate#>>'{inputs,SaveOnly}')::boolean,false) THEN 'save' ELSE 'fetch' END),
       coalesce((s.estimate#>>'{inputs,SaveOnly}')::boolean,false),
       (s.estimate#>>'{inputs,Objects}')::bigint,
       nullif(s.estimate#>>'{inputs,Follow,Band}','')::int,
       coalesce(nullif(s.estimate#>>'{inputs,Concurrency}','')::bigint,0),
       i.result_at, i.processed_at,
       (s.actual_usage->>'download_bytes')::bigint, (s.actual_usage->>'upload_bytes')::bigint,
       (s.actual_usage->>'worker_ms')::bigint, s.actual_duration_ms,
       i.task_status='succeeded' AND i.all_resolved
FROM discovery.submissions s JOIN discovery.inbox i USING(task_id)
WHERE s.task_id IS NOT NULL AND i.processed_at IS NOT NULL AND i.result_at IS NOT NULL
  AND s.spec->>'task_type'='scratch.project.metadata.v1'
ON CONFLICT DO NOTHING;

INSERT INTO discovery.collection_facts(task_id,group_name,project_id,occurred_at,applied_at,incremental,save_only,extension,reason,round,page,confirmed,success_count,total,saved,added,growth,from_at,to_at,succeeded)
SELECT s.task_id, s.spec->>'group', t.project_id, i.result_at, i.processed_at,
       coalesce((s.estimate->'inputs'->>'Incremental')::boolean,false),
       coalesce((s.estimate->'inputs'->>'SaveOnly')::boolean,false),
       s.estimate->'inputs'->>'Extension',
       nullif(s.estimate->'inputs'->>'Reason',''), coalesce((s.estimate->'inputs'->>'Round')::int,0),
       coalesce((s.estimate->'inputs'->>'Page')::bigint,0),
       coalesce((s.estimate->'inputs'->>'Confirmed')::bigint,0), coalesce((s.estimate->'inputs'->>'Success')::bigint,0),
       coalesce((s.estimate->'inputs'->>'Total')::bigint,0), coalesce((s.estimate->'inputs'->>'Saved')::bigint,0),
       coalesce((s.estimate->'inputs'->>'Added')::bigint,0), coalesce((s.estimate->'inputs'->>'Growth')::bigint,0),
       nullif(i.facts->'collection'->>'From','')::timestamptz,
       nullif(i.facts->'collection'->>'To','')::timestamptz,
       (i.facts->'collection'->>'Success')::boolean
FROM discovery.submissions s JOIN discovery.inbox i USING(task_id) JOIN discovery.targets t USING(target_id)
WHERE s.task_id IS NOT NULL AND i.processed_at IS NOT NULL AND i.result_at IS NOT NULL AND i.facts ? 'collection'
ON CONFLICT DO NOTHING;
