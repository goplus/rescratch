ALTER TABLE mirror.blobs DROP CONSTRAINT blobs_blob_kind_check,
    ADD CONSTRAINT blobs_blob_kind_check CHECK (blob_kind IN
        ('project', 'asset', 'thumbnail', 'raw_metadata', 'repository', 'avatar'));
ALTER TABLE sync.request_attempts DROP CONSTRAINT request_attempts_endpoint_kind_check,
    ADD CONSTRAINT request_attempts_endpoint_kind_check CHECK (endpoint_kind IN
        ('metadata', 'project_file', 'asset', 'asset_backup', 'thumbnail', 'avatar', 'comments'));

CREATE TABLE mirror.users (
    user_id bigint PRIMARY KEY CHECK (user_id > 0),
    username text NOT NULL CHECK (btrim(username) <> ''),
    avatar_blob_id bigint REFERENCES mirror.blobs (blob_id)
);

CREATE TABLE mirror.comments (
    project_id bigint NOT NULL REFERENCES mirror.projects (project_id),
    comment_id bigint NOT NULL CHECK (comment_id > 0),
    user_id bigint NOT NULL REFERENCES mirror.users (user_id),
    content text NOT NULL CHECK (btrim(content) <> ''),
    created_at timestamptz NOT NULL,
    PRIMARY KEY (project_id, comment_id)
);
CREATE INDEX comments_roots_idx ON mirror.comments (project_id, created_at DESC, comment_id DESC);
CREATE INDEX comments_user_idx ON mirror.comments (user_id, project_id);

ALTER TABLE sync.collection_run_results ADD COLUMN related_collection jsonb;
