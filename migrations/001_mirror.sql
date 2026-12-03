CREATE SCHEMA mirror;

CREATE TABLE mirror.collection_runs (
    run_id uuid PRIMARY KEY,
    config_path text NOT NULL,
    config_sha256 char(64) NOT NULL,
    configured_project_count integer NOT NULL CHECK (configured_project_count > 0),
    status text NOT NULL CHECK (status IN ('running', 'succeeded', 'failed', 'cancelled')),
    started_at timestamptz NOT NULL,
    finished_at timestamptz,
    requested_rps double precision NOT NULL,
    worker_count integer NOT NULL CHECK (worker_count > 0),
    throttle_count integer NOT NULL DEFAULT 0 CHECK (throttle_count >= 0),
    pause_count integer NOT NULL DEFAULT 0 CHECK (pause_count >= 0),
    control_events jsonb NOT NULL DEFAULT '[]' CHECK (jsonb_typeof(control_events) = 'array'),
    notes text
);
CREATE INDEX collection_runs_started_idx ON mirror.collection_runs (started_at DESC);
CREATE UNIQUE INDEX collection_runs_one_running_idx ON mirror.collection_runs ((true)) WHERE status = 'running';

CREATE TABLE mirror.projects (
    project_id bigint PRIMARY KEY CHECK (project_id > 0),
    author_user_id bigint,
    author_username text,
    title text,
    description text,
    instructions text,
    created_at timestamptz,
    shared_at timestamptz,
    remix_parent_id bigint CHECK (remix_parent_id <> project_id),
    remix_root_id bigint CHECK (remix_root_id <> project_id),
    status text NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'gone', 'error')),
    status_since timestamptz NOT NULL,
    current_version_id char(64),
    first_seen_at timestamptz NOT NULL,
    last_observed_at timestamptz NOT NULL,
    created_at_db timestamptz NOT NULL DEFAULT now(),
    updated_at_db timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX projects_author_idx ON mirror.projects (author_user_id);
CREATE INDEX projects_status_idx ON mirror.projects (status, last_observed_at DESC);
CREATE INDEX projects_shared_idx ON mirror.projects (shared_at DESC NULLS LAST);
CREATE INDEX projects_remix_parent_idx ON mirror.projects (remix_parent_id) WHERE remix_parent_id IS NOT NULL;
CREATE INDEX projects_remix_root_idx ON mirror.projects (remix_root_id) WHERE remix_root_id IS NOT NULL;

CREATE TABLE mirror.crawl_state (
    project_id bigint PRIMARY KEY REFERENCES mirror.projects,
    last_checked_at timestamptz,
    verified_modified_at timestamptz,
    last_file_verified_at timestamptz,
    fail_count integer NOT NULL DEFAULT 0 CHECK (fail_count >= 0),
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE mirror.blobs (
    blob_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    blob_kind text NOT NULL CONSTRAINT blobs_blob_kind_check
        CHECK (blob_kind IN ('project', 'asset', 'thumbnail', 'raw_metadata', 'repository')),
    hash_algorithm text NOT NULL CHECK (hash_algorithm IN ('sha256', 'md5')),
    content_hash text NOT NULL,
    object_key text NOT NULL UNIQUE,
    byte_size bigint NOT NULL CHECK (byte_size >= 0),
    content_type text,
    storage_encoding text NOT NULL DEFAULT 'identity' CHECK (storage_encoding IN ('identity', 'zstd')),
    stored_byte_size bigint CHECK (stored_byte_size >= 0),
    verification_status text NOT NULL DEFAULT 'verified'
        CHECK (verification_status IN ('pending', 'verified', 'missing', 'bad_hash')),
    first_seen_at timestamptz NOT NULL,
    last_seen_at timestamptz NOT NULL,
    last_verified_at timestamptz,
    created_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (blob_kind, hash_algorithm, content_hash)
);
CREATE INDEX blobs_status_idx ON mirror.blobs (verification_status, last_seen_at);

CREATE TABLE mirror.repositories (
    repo_id text PRIMARY KEY,
    main_commit_id text
);

CREATE TABLE mirror.repository_objects (
    repo_id text NOT NULL REFERENCES mirror.repositories,
    sha256 text NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    blob_id bigint NOT NULL REFERENCES mirror.blobs,
    PRIMARY KEY (repo_id, sha256)
);

CREATE TABLE mirror.repository_commits (
    repo_id text NOT NULL REFERENCES mirror.repositories,
    commit_id text NOT NULL,
    operation_id text NOT NULL,
    mode text NOT NULL CHECK (mode IN ('main', 'detached')),
    parent_commit_id text,
    tree_digest text NOT NULL CHECK (tree_digest ~ '^[0-9a-f]{64}$'),
    files jsonb NOT NULL CHECK (jsonb_typeof(files) = 'array'),
    PRIMARY KEY (repo_id, commit_id),
    UNIQUE (repo_id, operation_id), -- 重试按仓库和操作 ID 找回原提交。
    FOREIGN KEY (repo_id, parent_commit_id) REFERENCES mirror.repository_commits
);

ALTER TABLE mirror.repositories ADD FOREIGN KEY (repo_id, main_commit_id) REFERENCES mirror.repository_commits;

CREATE TABLE mirror.assets (
    md5ext text PRIMARY KEY CHECK (md5ext ~ '^[a-f0-9]{32}[.][a-z0-9]{1,16}$'),
    asset_id char(32) NOT NULL CHECK (asset_id = split_part(md5ext, '.', 1)),
    data_format text NOT NULL CHECK (data_format = split_part(md5ext, '.', 2)),
    blob_id bigint REFERENCES mirror.blobs,
    content_sha256 char(64),
    status text NOT NULL DEFAULT 'referenced' CHECK (status IN ('referenced', 'verified', 'missing', 'bad_hash', 'lost')),
    retry_count integer NOT NULL DEFAULT 0 CHECK (retry_count >= 0),
    first_seen_at timestamptz NOT NULL,
    last_seen_at timestamptz NOT NULL,
    last_checked_at timestamptz,
    last_error_code text
);
CREATE INDEX assets_status_idx ON mirror.assets (status, last_checked_at);
CREATE INDEX assets_blob_idx ON mirror.assets (blob_id);

CREATE TABLE mirror.project_versions (
    project_id bigint NOT NULL REFERENCES mirror.projects,
    version_id char(64) NOT NULL CHECK (version_id ~ '^[0-9a-f]{64}$'),
    format text NOT NULL,
    byte_size bigint NOT NULL CHECK (byte_size >= 0),
    project_blob_id bigint NOT NULL REFERENCES mirror.blobs,
    first_seen_at timestamptz NOT NULL,
    asset_count integer NOT NULL DEFAULT 0 CHECK (asset_count >= 0),
    missing_asset_count integer NOT NULL DEFAULT 0 CHECK (missing_asset_count BETWEEN 0 AND asset_count),
    complete boolean NOT NULL DEFAULT false,
    incomplete_reason text,
    PRIMARY KEY (project_id, version_id)
);
CREATE INDEX project_versions_project_time_idx ON mirror.project_versions (project_id, first_seen_at DESC);

-- 项目与当前版本相互引用，延迟到事务提交时校验，允许首次归档同时写入两行。
ALTER TABLE mirror.projects ADD CONSTRAINT projects_current_version_fk
    FOREIGN KEY (project_id, current_version_id) REFERENCES mirror.project_versions DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE mirror.project_version_assets (
    project_id bigint NOT NULL,
    version_id char(64) NOT NULL,
    md5ext text NOT NULL REFERENCES mirror.assets,
    status text NOT NULL CHECK (status IN ('ok', 'missing', 'bad_hash', 'lost')),
    first_seen_at timestamptz NOT NULL,
    last_checked_at timestamptz,
    PRIMARY KEY (project_id, version_id, md5ext),
    FOREIGN KEY (project_id, version_id) REFERENCES mirror.project_versions
);
CREATE INDEX project_version_assets_status_idx ON mirror.project_version_assets (status, last_checked_at);

CREATE TABLE mirror.observations (
    observation_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id bigint NOT NULL REFERENCES mirror.projects,
    run_id uuid NOT NULL REFERENCES mirror.collection_runs,
    observed_at timestamptz NOT NULL,
    result text NOT NULL CHECK (result IN ('ok', 'gone', 'error')),
    metadata_blob_id bigint REFERENCES mirror.blobs,
    project_blob_id bigint REFERENCES mirror.blobs,
    version_id char(64),
    upstream_modified_at timestamptz,
    request_count integer NOT NULL DEFAULT 0 CHECK (request_count >= 0),
    response_bytes bigint NOT NULL DEFAULT 0 CHECK (response_bytes >= 0),
    duration_ms bigint CHECK (duration_ms >= 0),
    error_code text,
    UNIQUE (run_id, project_id),
    FOREIGN KEY (project_id, version_id) REFERENCES mirror.project_versions,
    CHECK (result <> 'ok' OR version_id IS NOT NULL)
);
CREATE INDEX observations_project_idx ON mirror.observations (project_id, observed_at DESC);
CREATE INDEX observations_project_version_ok_idx
    ON mirror.observations (project_id, version_id, observed_at DESC, observation_id DESC)
    INCLUDE (upstream_modified_at)
    WHERE result = 'ok';

CREATE TABLE mirror.collection_run_results (
    run_id uuid NOT NULL REFERENCES mirror.collection_runs,
    project_id bigint NOT NULL CHECK (project_id > 0),
    status text NOT NULL CHECK (status IN ('pending', 'collecting', 'complete', 'partial', 'inaccessible', 'failed')),
    observation_id bigint REFERENCES mirror.observations,
    version_id char(64),
    missing_asset_count integer NOT NULL DEFAULT 0 CHECK (missing_asset_count >= 0),
    missing_assets jsonb NOT NULL DEFAULT '[]',
    attempt_count integer NOT NULL DEFAULT 0,
    error_code text,
    started_at timestamptz,
    finished_at timestamptz,
    PRIMARY KEY (run_id, project_id),
    CHECK (missing_asset_count = jsonb_array_length(missing_assets)),
    CHECK (status IN ('pending', 'collecting') OR finished_at IS NOT NULL)
);
CREATE INDEX collection_run_results_status_idx ON mirror.collection_run_results (run_id, status);
CREATE INDEX collection_run_results_project_idx ON mirror.collection_run_results (project_id, run_id DESC);

CREATE TABLE mirror.version_history (
    history_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id bigint NOT NULL REFERENCES mirror.projects,
    version_id char(64) NOT NULL,
    previous_version_id char(64),
    observed_at timestamptz NOT NULL,
    upstream_modified_at timestamptz,
    reason text NOT NULL CHECK (reason IN ('first_seen', 'content_changed', 'content_reverted')),
    observation_id bigint NOT NULL UNIQUE REFERENCES mirror.observations,
    FOREIGN KEY (project_id, version_id) REFERENCES mirror.project_versions,
    FOREIGN KEY (project_id, previous_version_id) REFERENCES mirror.project_versions
);
CREATE INDEX version_history_project_idx ON mirror.version_history (project_id, observed_at DESC, observation_id DESC);

CREATE TABLE mirror.project_attribute_history (
    attribute_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id bigint NOT NULL REFERENCES mirror.projects,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz CHECK (valid_to > valid_from),
    title text,
    description text,
    instructions text,
    thumbnail_blob_id bigint REFERENCES mirror.blobs,
    metadata_hash char(64) NOT NULL,
    source_observation_id bigint NOT NULL REFERENCES mirror.observations
);
CREATE UNIQUE INDEX project_attribute_current_idx ON mirror.project_attribute_history (project_id) WHERE valid_to IS NULL;
CREATE INDEX project_attribute_history_idx ON mirror.project_attribute_history (project_id, valid_from DESC);

CREATE TABLE mirror.project_metric_history (
    metric_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    project_id bigint NOT NULL REFERENCES mirror.projects,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz CHECK (valid_to > valid_from),
    views bigint CHECK (views >= 0),
    loves bigint CHECK (loves >= 0),
    favorites bigint CHECK (favorites >= 0),
    remixes bigint CHECK (remixes >= 0),
    comments bigint CHECK (comments >= 0),
    source_observation_id bigint NOT NULL REFERENCES mirror.observations
);
CREATE UNIQUE INDEX project_metric_current_idx ON mirror.project_metric_history (project_id) WHERE valid_to IS NULL;
CREATE INDEX project_metric_history_idx ON mirror.project_metric_history (project_id, valid_from DESC);

CREATE TABLE mirror.raw_metadata_snapshots (
    project_id bigint NOT NULL REFERENCES mirror.projects,
    observed_at timestamptz NOT NULL,
    blob_id bigint NOT NULL REFERENCES mirror.blobs,
    metadata_hash char(64) NOT NULL,
    source_observation_id bigint NOT NULL UNIQUE REFERENCES mirror.observations,
    PRIMARY KEY (project_id, observed_at)
);
CREATE INDEX raw_metadata_hash_idx ON mirror.raw_metadata_snapshots (project_id, metadata_hash);

CREATE TABLE mirror.request_attempts (
    request_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    run_id uuid NOT NULL REFERENCES mirror.collection_runs,
    project_id bigint NOT NULL,
    endpoint_kind text NOT NULL CHECK (endpoint_kind IN ('metadata', 'project_file', 'asset', 'asset_backup', 'thumbnail')),
    target_identifier text NOT NULL,
    requested_at timestamptz NOT NULL,
    first_byte_ms bigint CHECK (first_byte_ms >= 0),
    duration_ms bigint NOT NULL CHECK (duration_ms >= 0),
    http_status smallint,
    response_bytes bigint CHECK (response_bytes >= 0),
    retry_number integer NOT NULL DEFAULT 0,
    error_code text,
    cache_status text,
    succeeded boolean NOT NULL
);
CREATE INDEX request_attempts_run_idx ON mirror.request_attempts (run_id, project_id, requested_at);
CREATE INDEX request_attempts_endpoint_idx ON mirror.request_attempts (endpoint_kind, requested_at DESC);
CREATE INDEX request_attempts_error_idx ON mirror.request_attempts (error_code, requested_at DESC) WHERE error_code IS NOT NULL;
