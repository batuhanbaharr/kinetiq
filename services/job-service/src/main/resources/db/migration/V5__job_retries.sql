ALTER TABLE jobs
    ADD COLUMN attempts smallint NOT NULL DEFAULT 0,
    ADD COLUMN retry_at timestamptz,
    DROP CONSTRAINT jobs_state_check,
    ADD CONSTRAINT jobs_state_check CHECK (state IN ('QUEUED', 'RUNNING', 'SUCCEEDED', 'RETRY_WAIT', 'FAILED'));

-- V4 advanced the token once per claim. Preserve live owners even above today's limit.
UPDATE jobs SET attempts = least(fencing_token, 3) WHERE state <> 'QUEUED';

ALTER TABLE jobs ADD CONSTRAINT jobs_retry_check CHECK (
    attempts BETWEEN 0 AND 3
    AND (state = 'RETRY_WAIT') = (retry_at IS NOT NULL)
    AND (state <> 'RETRY_WAIT' OR attempts < 3)
    AND (state <> 'RUNNING' OR attempts > 0 OR fencing_token = 0)
    AND (state <> 'QUEUED' OR attempts = 0)
);

-- Every poll looks for expired executions, even when the queue is empty.
CREATE INDEX jobs_running_expiry ON jobs (lease_expires_at, id) WHERE state = 'RUNNING';

-- Keep terminal history out of the ordered candidate scan.
CREATE INDEX jobs_claimable ON jobs (id) WHERE state IN ('QUEUED', 'RETRY_WAIT');
