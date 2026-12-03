ALTER TABLE mirror.blobs ADD COLUMN storage_sha256 text
    CHECK (storage_sha256 ~ '^[0-9a-f]{64}$');

CREATE INDEX repository_objects_sha256_idx ON mirror.repository_objects (sha256);
CREATE INDEX repository_objects_blob_id_idx ON mirror.repository_objects (blob_id);
