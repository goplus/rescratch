CREATE SCHEMA archive;
CREATE TABLE archive.projects (
    project_id bigint PRIMARY KEY CHECK (project_id > 0),
    title text NOT NULL DEFAULT '',
    author text NOT NULL DEFAULT '',
    format text CHECK (format IN ('scratch1_binary','scratch2_json','sb2_zip','scratch3_json')),
    version bytea CHECK (octet_length(version) = 32),
    missing_assets jsonb NOT NULL DEFAULT '{}' CHECK (jsonb_typeof(missing_assets) = 'object'),
    modified_at timestamptz,
    archived_at timestamptz,
    source_size bigint NOT NULL DEFAULT 0,
    version_count bigint NOT NULL DEFAULT 0,
    asset_count integer NOT NULL DEFAULT 0,
    operation text NOT NULL DEFAULT '',
    revision bigint NOT NULL DEFAULT 0,
    CHECK ((version IS NULL) = (format IS NULL)),
    CHECK ((version IS NULL) = (archived_at IS NULL)),
    CHECK (version IS NOT NULL OR missing_assets = '{}')
);
