CREATE TABLE mirror.partners (
    partner_id text PRIMARY KEY,
    disabled boolean NOT NULL DEFAULT false
);

CREATE TABLE mirror.partner_tokens (
    token_id uuid PRIMARY KEY,
    partner_id text NOT NULL REFERENCES mirror.partners,
    digest bytea NOT NULL UNIQUE CHECK (octet_length(digest) = 32),
    expires_at timestamptz NOT NULL,
    revoked_at timestamptz
);

-- NULL 保留给官方采集和旧仓库，第三方不能通过重建同名仓库认领。
ALTER TABLE mirror.repositories ADD COLUMN owner_id text REFERENCES mirror.partners,
    ADD COLUMN is_public boolean NOT NULL DEFAULT false,
    ADD CHECK (NOT is_public OR owner_id IS NOT NULL);

CREATE TABLE mirror.partner_imports (
    partner_id text NOT NULL REFERENCES mirror.partners,
    request_id text NOT NULL,
    project_id bigint NOT NULL,
    requested_version text NOT NULL,
    source_version text NOT NULL,
    repo_id text NOT NULL,
    commit_id text NOT NULL,
    PRIMARY KEY (partner_id, request_id),
    FOREIGN KEY (repo_id, commit_id) REFERENCES mirror.repository_commits
);
