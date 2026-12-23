CREATE TABLE job_succeeded_outbox (
    event_id uuid PRIMARY KEY,
    job_id uuid NOT NULL UNIQUE REFERENCES jobs (id),
    payload json NOT NULL,
    next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    failed_attempts integer NOT NULL DEFAULT 0 CHECK (failed_attempts >= 0),
    published_at timestamptz
);

CREATE INDEX job_succeeded_pending ON job_succeeded_outbox (next_attempt_at, event_id)
    WHERE published_at IS NULL;
