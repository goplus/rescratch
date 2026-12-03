ALTER TABLE mirror.projects ADD COLUMN repo_id text UNIQUE REFERENCES mirror.repositories;
ALTER TABLE mirror.projects ADD UNIQUE (project_id, repo_id);

ALTER TABLE mirror.project_versions
    ADD COLUMN repo_id text,
    ADD COLUMN commit_id text,
    ADD FOREIGN KEY (project_id, repo_id) REFERENCES mirror.projects (project_id, repo_id),
    ADD FOREIGN KEY (repo_id, commit_id) REFERENCES mirror.repository_commits MATCH FULL;

ALTER TABLE mirror.observations
    ADD COLUMN repo_id text,
    ADD COLUMN commit_id text,
    ADD FOREIGN KEY (project_id, repo_id) REFERENCES mirror.projects (project_id, repo_id),
    ADD FOREIGN KEY (repo_id, commit_id) REFERENCES mirror.repository_commits MATCH FULL;

CREATE TABLE mirror.sync_commit_plans (
    run_id uuid NOT NULL,
    project_id bigint NOT NULL,
    repo_id text NOT NULL,
    operation_id text NOT NULL,
    request jsonb NOT NULL,
    publication jsonb NOT NULL,
    PRIMARY KEY (run_id, project_id),
    FOREIGN KEY (run_id, project_id) REFERENCES mirror.collection_run_results
);

CREATE TABLE mirror.pending_source_retries (
    project_id bigint PRIMARY KEY,
    repo_id text NOT NULL,
    source_sha256 text NOT NULL CHECK (source_sha256 ~ '^[0-9a-f]{64}$'),
    observed_at timestamptz NOT NULL,
    modified timestamptz
);
