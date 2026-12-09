CREATE TABLE sync.schedule_submissions (
    submission_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    requested_by text NOT NULL,
    client_request_id text NOT NULL,
    status text NOT NULL CHECK (status IN ('submitting', 'accepted', 'failed', 'unknown')),
    run_id uuid REFERENCES sync.collection_runs,
    attempt_count integer NOT NULL CHECK (attempt_count > 0),
    started_at timestamptz NOT NULL,
    updated_at timestamptz NOT NULL,
    error_code text,
    sent boolean NOT NULL DEFAULT false,
    prior_uncertain boolean NOT NULL DEFAULT false,
    deadline_at timestamptz,
    UNIQUE (requested_by, client_request_id),
    CHECK ((status = 'accepted') = (run_id IS NOT NULL)),
    CHECK ((status = 'submitting') = (deadline_at IS NOT NULL)),
    CHECK ((status IN ('failed', 'unknown')) = (error_code IS NOT NULL))
);

CREATE INDEX schedule_submissions_cursor_idx
    ON sync.schedule_submissions (started_at DESC, submission_id DESC);
