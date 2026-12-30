-- A pending recount survives process restarts. Existing counts were computed synchronously.
ALTER TABLE archive.projects ADD COLUMN recount_at timestamptz;
CREATE INDEX projects_recount ON archive.projects(recount_at, project_id) WHERE recount_at IS NOT NULL;
