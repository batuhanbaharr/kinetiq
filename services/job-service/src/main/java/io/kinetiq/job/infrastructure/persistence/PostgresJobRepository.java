package io.kinetiq.job.infrastructure.persistence;

import java.util.Optional;
import java.util.UUID;

import io.kinetiq.job.domain.Job;
import io.kinetiq.job.domain.JobRepository;
import org.springframework.jdbc.core.DataClassRowMapper;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class PostgresJobRepository implements JobRepository {
    private static final RowMapper<Job> JOB = DataClassRowMapper.newInstance(Job.class);

    private final JdbcClient jdbc;

    PostgresJobRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Job insertOrGet(UUID tenant, String key, String fixtureId) {
        Optional<Job> inserted = jdbc.sql("""
                INSERT INTO jobs (id, tenant_id, idempotency_key, fixture_id)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
                RETURNING id, tenant_id, fixture_id, state AS status, page_count
                """).params(UUID.randomUUID(), tenant, key, fixtureId).query(JOB).optional();
        if (inserted.isPresent()) {
            return inserted.get();
        }

        // Under READ COMMITTED a second statement sees the concurrent winner.
        return jdbc.sql("""
                SELECT id, tenant_id, fixture_id, state AS status, page_count
                FROM jobs WHERE tenant_id = ? AND idempotency_key = ?
                """).params(tenant, key).query(JOB).single();
    }

    @Override
    public Optional<Job> claimQueued() {
        return claimQueued(false);
    }

    @Override
    public Optional<Job> claimQueuedPdf() {
        return claimQueued(true);
    }

    private Optional<Job> claimQueued(boolean pdfOnly) {
        return jdbc.sql("""
                WITH candidate AS (
                    SELECT id FROM jobs
                    WHERE state = 'QUEUED'
                      AND (NOT ? OR fixture_id = 'sample-pdf')
                    ORDER BY id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE jobs AS job
                SET state = 'RUNNING'
                FROM candidate
                WHERE job.id = candidate.id
                RETURNING job.id, job.tenant_id, job.fixture_id, job.state AS status, job.page_count
                """).param(pdfOnly).query(JOB).optional();
    }

    @Override
    public boolean completePdf(UUID tenant, UUID id, int pageCount) {
        return jdbc.sql("""
                UPDATE jobs SET state = 'SUCCEEDED', page_count = ?
                WHERE tenant_id = ? AND id = ? AND state = 'RUNNING' AND fixture_id = 'sample-pdf'
                """).params(pageCount, tenant, id).update() == 1;
    }

    @Override
    public Optional<Job> find(UUID tenant, UUID id) {
        return jdbc.sql("""
                SELECT id, tenant_id, fixture_id, state AS status, page_count
                FROM jobs WHERE tenant_id = ? AND id = ?
                """)
                .params(tenant, id).query(JOB).optional();
    }
}
