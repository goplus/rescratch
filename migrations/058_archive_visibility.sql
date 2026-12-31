-- Existing rows stay hidden until the offline backfill verifies their status.
ALTER TABLE archive.projects
    ADD COLUMN status text CHECK (status IN ('active','gone','error')),
    ADD COLUMN first_seen_at timestamptz,
    ADD COLUMN last_observed_at timestamptz;
ALTER TABLE archive.projects ALTER COLUMN status SET DEFAULT 'active';

CREATE INDEX projects_active_author ON archive.projects(author_id, project_id)
    WHERE status='active' AND author_id IS NOT NULL;
CREATE INDEX projects_observed ON archive.projects
    (coalesce(last_observed_at, archived_at) DESC NULLS LAST, project_id);
CREATE INDEX project_versions_recent ON archive.project_versions(archived_at DESC, project_id DESC, version DESC);
