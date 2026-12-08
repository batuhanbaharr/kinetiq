CREATE TABLE jobs (
    id uuid PRIMARY KEY,
    tenant_id uuid NOT NULL,
    idempotency_key varchar(128) COLLATE "C" NOT NULL
        CHECK (idempotency_key ~ '^[A-Za-z0-9._-]{1,128}$'),
    fixture_id text NOT NULL CHECK (fixture_id IN ('sample-pdf', 'sample-image')),
    state text NOT NULL DEFAULT 'QUEUED' CHECK (state = 'QUEUED'),
    UNIQUE (tenant_id, idempotency_key)
);
