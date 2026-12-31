-- Existing versions retain their verified or missing inventory.
ALTER TABLE archive.projects ADD COLUMN on_demand boolean NOT NULL DEFAULT false,
 ADD CONSTRAINT archive_on_demand_source CHECK
 (NOT on_demand OR (version IS NOT NULL AND asset_count > 0 AND missing_assets = '{}'::jsonb));
