-- 独立于 Sync 运行记录。所有持续时间和执行位计费量以毫秒为单位。
CREATE SCHEMA scheduler;

CREATE TABLE scheduler.scheduling_groups (
    id text PRIMARY KEY CHECK (btrim(id) <> ''),
    name text NOT NULL,
    weight bigint NOT NULL CHECK (weight > 0),
    billing_resource text NOT NULL DEFAULT 'slot_ms' CHECK (billing_resource = 'slot_ms'),
    fairness_window_ms bigint CHECK (fairness_window_ms > 0),
    max_concurrency integer NOT NULL CHECK (max_concurrency > 0),
    queue_capacity integer CHECK (queue_capacity > 0),
    aging_after_ms bigint NOT NULL DEFAULT 60000 CHECK (aging_after_ms >= 0),
    fairness_settled_usage bigint NOT NULL DEFAULT 0 CHECK (fairness_settled_usage >= 0),
    fairness_reserved_usage bigint NOT NULL DEFAULT 0 CHECK (fairness_reserved_usage >= 0),
    fairness_window_started_at timestamptz NOT NULL DEFAULT now(),
    enabled boolean NOT NULL DEFAULT true,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE scheduler.resource_pools (
    id text PRIMARY KEY CHECK (btrim(id) <> ''),
    name text NOT NULL,
    resource text NOT NULL CHECK (btrim(resource) <> ''),
    unit text NOT NULL CHECK (btrim(unit) <> ''),
    mode text NOT NULL CHECK (mode IN ('window','rate','concurrency')),
    scope_id text NOT NULL CHECK (btrim(scope_id) <> ''),
    capacity bigint NOT NULL CHECK (capacity > 0),
    reserved bigint NOT NULL DEFAULT 0 CHECK (reserved >= 0),
    consumed bigint NOT NULL DEFAULT 0 CHECK (consumed >= 0),
    window_ms bigint CHECK (window_ms > 0),
    window_started_at timestamptz,
    window_ends_at timestamptz,
    cooldown_until timestamptz,
    enabled boolean NOT NULL DEFAULT true,
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((mode = 'window') = (window_ms IS NOT NULL)),
    CHECK ((window_started_at IS NULL) = (window_ends_at IS NULL)),
    CHECK (window_started_at IS NULL OR (mode = 'window' AND window_started_at < window_ends_at)),
    CHECK (mode = 'window' OR consumed = 0),
    CHECK (mode <> 'rate' OR reserved = 0)
);

CREATE TABLE scheduler.executors (
    id text PRIMARY KEY CHECK (btrim(id) <> ''),
    name text NOT NULL,
    endpoint text NOT NULL CHECK (btrim(endpoint) <> ''),
    task_types text[] NOT NULL CHECK (cardinality(task_types) > 0),
    resource_pool_ids text[] NOT NULL DEFAULT '{}',
    max_concurrency integer NOT NULL CHECK (max_concurrency >= 0),
    enabled boolean NOT NULL DEFAULT true,
    session_id text,
    last_heartbeat_at timestamptz,
    latest_snapshot jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    CHECK ((last_heartbeat_at IS NULL) = (latest_snapshot IS NULL)),
    CHECK (latest_snapshot IS NULL OR
        (session_id IS NOT NULL AND latest_snapshot @> jsonb_build_object('executor_id',id,'session_id',session_id)))
);

-- 资源必须是已知累计量。JSON null、负数、小数和超出 int64 的值均不能入账。
CREATE FUNCTION scheduler.valid_usage(v jsonb) RETURNS boolean
    LANGUAGE sql IMMUTABLE STRICT AS $$
    SELECT CASE WHEN jsonb_typeof(v) <> 'object' THEN false ELSE NOT EXISTS (
        SELECT 1 FROM jsonb_each(v)
        WHERE key NOT IN ('http_requests','download_bytes','upload_bytes','worker_ms')
           OR jsonb_typeof(value) <> 'number'
           OR value::text !~ '^[0-9]+$'
           OR value > '9223372036854775807'::jsonb
    ) END
$$;

CREATE TABLE scheduler.tasks (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    submitter text NOT NULL CHECK (btrim(submitter) <> ''),
    work_key text NOT NULL CHECK (btrim(work_key) <> ''),
    dedupe_key text CHECK (btrim(dedupe_key) <> ''),
    task_type text NOT NULL CHECK (btrim(task_type) <> ''),
    input_digest text NOT NULL CHECK (input_digest ~ '^[0-9a-f]{64}$'),
    -- 保留数值字面量，重读后计算相同摘要。
    payload json NOT NULL CHECK (payload IS JSON WITH UNIQUE KEYS AND json_typeof(payload) <> 'null'),
    group_id text NOT NULL REFERENCES scheduler.scheduling_groups,
    expected_value bigint NOT NULL CHECK (expected_value >= 0),
    estimated_usage jsonb NOT NULL DEFAULT '{}' CHECK (scheduler.valid_usage(estimated_usage)),
    estimated_duration_ms bigint CHECK (estimated_duration_ms > 0),
    eligible_at timestamptz NOT NULL,
    due_at timestamptz,
    expires_at timestamptz CHECK (expires_at > eligible_at),
    status text NOT NULL DEFAULT 'queued' CHECK (status IN
        ('queued','leased','running','succeeded','failed','cancelled','expired')),
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (submitter, work_key)
);
CREATE INDEX tasks_ready_idx ON scheduler.tasks (group_id, eligible_at, id) WHERE status = 'queued';
CREATE INDEX tasks_expiry_idx ON scheduler.tasks (expires_at) WHERE status = 'queued' AND expires_at IS NOT NULL;

CREATE TABLE scheduler.task_attempts (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id uuid NOT NULL REFERENCES scheduler.tasks,
    attempt_no integer NOT NULL CHECK (attempt_no > 0),
    executor_id text NOT NULL REFERENCES scheduler.executors,
    dispatch_id uuid NOT NULL UNIQUE,
    lease_id uuid NOT NULL,
    lease_expires_at timestamptz,
    status text NOT NULL CHECK (status IN
        ('created','accepted','running','succeeded','failed','cancelled','unknown','expired')),
    last_report_seq bigint NOT NULL DEFAULT 0 CHECK (last_report_seq >= 0),
    checkpoint jsonb,
    checkpoint_version bigint NOT NULL DEFAULT 0 CHECK (checkpoint_version >= 0),
    effective_usage jsonb NOT NULL CHECK (scheduler.valid_usage(effective_usage)),
    effective_duration_ms bigint NOT NULL CHECK (effective_duration_ms > 0),
    reserved_usage jsonb NOT NULL CHECK (scheduler.valid_usage(reserved_usage)),
    reservation_refs jsonb NOT NULL,
    actual_usage jsonb NOT NULL DEFAULT '{}' CHECK (scheduler.valid_usage(actual_usage)),
    duration_ms bigint CHECK (duration_ms >= 0),
    started_at timestamptz,
    finished_at timestamptz,
    settled_at timestamptz,
    error_code text,
    error_message text,
    result jsonb,
    UNIQUE (task_id, attempt_no),
    CHECK (finished_at >= started_at),
    CHECK (settled_at IS NULL OR status IN ('succeeded','failed','cancelled','expired'))
);
-- unknown 在对账前仍然占位。
CREATE UNIQUE INDEX attempts_unsettled_idx ON scheduler.task_attempts (task_id) WHERE settled_at IS NULL;
CREATE INDEX executor_unsettled_idx ON scheduler.task_attempts (executor_id) WHERE settled_at IS NULL;

CREATE TABLE scheduler.events (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    task_id uuid REFERENCES scheduler.tasks,
    attempt_id uuid REFERENCES scheduler.task_attempts,
    executor_id text REFERENCES scheduler.executors,
    event_type text NOT NULL CHECK (btrim(event_type) <> ''),
    sequence bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    published_at timestamptz,
    payload jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX events_unpublished_idx ON scheduler.events (sequence) WHERE published_at IS NULL;
CREATE INDEX events_task_idx ON scheduler.events (task_id, sequence);

-- 插队计数与 EWMA 状态跨重启保留，不从队列长度推算。
CREATE TABLE scheduler.scheduler_state (
    scope_id text PRIMARY KEY CHECK (btrim(scope_id) <> ''),
    normal_dispatch_count bigint NOT NULL DEFAULT 0 CHECK (normal_dispatch_count >= 0),
    emergency_credit bigint NOT NULL DEFAULT 1 CHECK (emergency_credit >= 0),
    emergency_credit_limit bigint NOT NULL DEFAULT 19 CHECK (emergency_credit_limit >= emergency_credit),
    emergency_ratio numeric NOT NULL DEFAULT 0.05 CHECK (emergency_ratio >= 0 AND emergency_ratio < 1),
    urgent_slack_ms bigint NOT NULL DEFAULT 5000 CHECK (urgent_slack_ms >= 0),
    dispatch_delay_guard_ms bigint NOT NULL DEFAULT 0 CHECK (dispatch_delay_guard_ms >= 0),
    estimator_alpha double precision NOT NULL DEFAULT 0.2 CHECK (estimator_alpha > 0 AND estimator_alpha <= 1),
    ratio_min double precision NOT NULL DEFAULT 0.25 CHECK (ratio_min > 0 AND ratio_min <= 1),
    ratio_max double precision NOT NULL DEFAULT 4 CHECK (ratio_max >= 1 AND ratio_max < 'Infinity'),
    leader_epoch bigint NOT NULL DEFAULT 0 CHECK (leader_epoch >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE scheduler.estimator_states (
    id uuid PRIMARY KEY DEFAULT gen_random_uuid(),
    scope_type text NOT NULL CHECK (scope_type IN ('task_type','task_type_executor','executor','resource_scope')),
    scope_id text NOT NULL CHECK (btrim(scope_id) <> ''),
    metric text NOT NULL CHECK (btrim(metric) <> ''),
    estimate double precision NOT NULL CHECK (estimate >= 0 AND estimate < 'Infinity'),
    alpha double precision NOT NULL CHECK (alpha > 0 AND alpha <= 1),
    sample_count bigint NOT NULL DEFAULT 0 CHECK (sample_count >= 0),
    model_version text NOT NULL CHECK (btrim(model_version) <> ''),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (scope_type, scope_id, metric, model_version)
);
