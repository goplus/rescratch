CREATE INDEX IF NOT EXISTS catalog_source_publication_cursor_idx
    ON mirror.catalog_publication_operations (published_at DESC, observation_id DESC)
    WHERE observation_id IS NOT NULL
      AND receipt_json->>'versionId' IS NOT NULL
      AND receipt_json->>'commitId' IS NOT NULL;

CREATE INDEX IF NOT EXISTS catalog_source_publication_version_time_idx
    ON mirror.catalog_publication_operations
        (project_id, (receipt_json->>'versionId'), published_at, observation_id)
    WHERE observation_id IS NOT NULL
      AND receipt_json->>'versionId' IS NOT NULL
      AND receipt_json->>'commitId' IS NOT NULL;
