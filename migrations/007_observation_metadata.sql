ALTER TABLE mirror.observations
    ADD COLUMN metadata_snapshot jsonb,
    ADD COLUMN thumbnail_blob_id bigint REFERENCES mirror.blobs;
