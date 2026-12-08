CREATE INDEX collection_run_results_finished_cursor_idx
    ON sync.collection_run_results (finished_at DESC, run_id DESC, project_id DESC)
    WHERE finished_at IS NOT NULL;
