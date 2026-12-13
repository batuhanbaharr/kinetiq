ALTER TABLE jobs
    ADD COLUMN page_count integer,
    DROP CONSTRAINT jobs_state_check,
    ADD CONSTRAINT jobs_state_check CHECK (state IN ('QUEUED', 'RUNNING', 'SUCCEEDED')),
    ADD CONSTRAINT jobs_pdf_result_check CHECK (
        (state = 'SUCCEEDED' AND fixture_id = 'sample-pdf' AND page_count IS NOT NULL AND page_count > 0)
        OR (state <> 'SUCCEEDED' AND page_count IS NULL)
    );
