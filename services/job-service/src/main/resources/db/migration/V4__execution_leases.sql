ALTER TABLE jobs
    ADD COLUMN fencing_token bigint NOT NULL DEFAULT 0 CHECK (fencing_token >= 0),
    ADD COLUMN lease_expires_at timestamptz;

-- Pre-upgrade executions have no valid owner. Leave them expired for recovery.
UPDATE jobs SET lease_expires_at = '-infinity' WHERE state = 'RUNNING';

ALTER TABLE jobs ADD CONSTRAINT jobs_lease_check CHECK (
    (state = 'RUNNING') = (lease_expires_at IS NOT NULL)
    AND (state <> 'RUNNING' OR fencing_token > 0 OR lease_expires_at = '-infinity')
);
