INSERT INTO sync.collection_runs
    (run_id, config_path, configured_project_count, status, started_at, finished_at, requested_rps, worker_count)
VALUES
    ('00000000-0000-0000-0000-000000000011', 'smoke', 2, 'succeeded', now() - interval '2 days', now() - interval '3 hours', 1, 1),
    ('00000000-0000-0000-0000-000000000012', 'smoke', 4, 'succeeded', now() - interval '2 hours', now() - interval '15 minutes', 1, 1);

INSERT INTO sync.collection_run_results
    (run_id, project_id, status, phase, attempt_count, finished_at, error_code)
VALUES
    ('00000000-0000-0000-0000-000000000011', 9007199254740993, 'failed', 'downloading', 3, now() - interval '3 hours', 'PROJECT_FILE_FORBIDDEN'),
    ('00000000-0000-0000-0000-000000000011', 21, 'complete', 'publishing', 1, now() - interval '25 hours', NULL),
    ('00000000-0000-0000-0000-000000000012', 9007199254740993, 'failed', 'publishing', 2, now() - interval '1 hour', 'ARCHIVE_UNAVAILABLE'),
    ('00000000-0000-0000-0000-000000000012', 42, 'failed', NULL, 1, now() - interval '30 minutes', NULL),
    ('00000000-0000-0000-0000-000000000012', 23, 'partial', 'publishing', 1, now() - interval '25 minutes', NULL),
    ('00000000-0000-0000-0000-000000000012', 24, 'inaccessible', 'checking', 1, now() - interval '15 minutes', NULL);
