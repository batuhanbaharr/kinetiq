CREATE TABLE job_capacity (
    fixture_id text PRIMARY KEY,
    max_active integer NOT NULL CHECK (max_active > 0)
);

INSERT INTO job_capacity (fixture_id, max_active)
VALUES ('sample-pdf', 64), ('sample-image', 8);

CREATE INDEX jobs_active_by_fixture ON jobs (fixture_id)
    WHERE state IN ('QUEUED', 'RUNNING', 'RETRY_WAIT');
