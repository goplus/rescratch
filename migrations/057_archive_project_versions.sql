-- Apply before the offline backfill. Keep recount_at for rollback to 054.
ALTER TABLE archive.projects
    ADD COLUMN author_id bigint,
    ADD COLUMN description text,
    ADD COLUMN instructions text,
    ADD COLUMN remix_parent_id bigint,
    ADD COLUMN remix_root_id bigint,
    ADD COLUMN created_at timestamptz,
    ADD COLUMN shared_at timestamptz;

CREATE TABLE archive.project_versions (
    project_id bigint NOT NULL REFERENCES archive.projects,
    version bytea NOT NULL CHECK (octet_length(version) = 32),
    format text NOT NULL CHECK (format IN ('scratch1_binary','scratch2_json','sb2_zip','scratch3_json')),
    modified_at timestamptz,
    archived_at timestamptz NOT NULL,
    PRIMARY KEY (project_id, version)
);
CREATE INDEX project_versions_history ON archive.project_versions(project_id, archived_at DESC, version DESC);
