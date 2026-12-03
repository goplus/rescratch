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
    UNIQUE (repo_id, operation_id),
    FOREIGN KEY (repo_id, parent_commit_id) REFERENCES mirror.repository_commits
);

ALTER TABLE mirror.repositories ADD FOREIGN KEY (repo_id, main_commit_id) REFERENCES mirror.repository_commits;

ALTER TABLE mirror.assets ADD COLUMN IF NOT EXISTS content_sha256 char(64);

ALTER TABLE mirror.blobs
    DROP CONSTRAINT IF EXISTS blobs_blob_kind_check,
    ADD CHECK (blob_kind IN ('project', 'asset', 'thumbnail', 'raw_metadata', 'repository'));
