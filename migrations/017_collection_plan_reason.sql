ALTER TABLE sync.collection_run_results ADD COLUMN plan_reason text
    CHECK (plan_reason IN ('UNCHANGED', 'MODIFIED', 'PENDING_RETRY', 'ASSET_GAP', 'THUMBNAIL_MISSING'));

UPDATE sync.collection_run_results
SET plan_reason = last_failure_reason, last_failure_reason = NULL
WHERE last_failure_reason IN ('UNCHANGED', 'MODIFIED', 'PENDING_RETRY', 'ASSET_GAP', 'THUMBNAIL_MISSING');
