CREATE TABLE successful_jobs (
    event_id uuid PRIMARY KEY,
    job_id uuid NOT NULL UNIQUE,
    tenant_id uuid NOT NULL,
    occurred_at timestamptz NOT NULL,
    page_count integer NOT NULL CHECK (page_count > 0)
);

CREATE INDEX successful_jobs_by_tenant ON successful_jobs (tenant_id);
