ALTER TABLE archive.projects
    ADD COLUMN loves bigint,
    ADD COLUMN favorites bigint,
    ADD COLUMN metrics_observed_at timestamptz;
