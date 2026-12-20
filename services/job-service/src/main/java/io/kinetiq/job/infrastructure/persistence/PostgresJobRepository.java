package io.kinetiq.job.infrastructure.persistence;

import java.util.Optional;
import java.util.UUID;

import io.kinetiq.job.domain.Job;
import io.kinetiq.job.domain.JobClaim;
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
    public Optional<JobClaim> claimNext() {
        return claimNext(false);
    }

    @Override
    public Optional<JobClaim> claimNextPdf() {
        return claimNext(true);
    }

    private Optional<JobClaim> claimNext(boolean pdfOnly) {
        return jdbc.sql("""
                WITH candidate AS (
                    SELECT id FROM jobs
                    WHERE (state = 'QUEUED'
                           OR (state = 'RUNNING' AND lease_expires_at <= clock_timestamp()))
                      AND (NOT ? OR fixture_id = 'sample-pdf')
                    ORDER BY id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE jobs AS job
                SET state = 'RUNNING',
                    fencing_token = job.fencing_token + 1,
                    lease_expires_at = clock_timestamp() + interval '1 minute'
                FROM candidate
                WHERE job.id = candidate.id
                RETURNING job.id, job.tenant_id, job.fixture_id, job.state AS status, job.page_count,
                          job.fencing_token
                """).param(pdfOnly)
                .query((rs, row) -> new JobClaim(JOB.mapRow(rs, row), rs.getLong("fencing_token")))
                .optional();
    }

    @Override
    public boolean completePdf(UUID tenant, UUID id, long fencingToken, int pageCount) {
        return jdbc.sql("""
                WITH owned AS (
                    SELECT id, lease_expires_at FROM jobs
                    WHERE tenant_id = ? AND id = ? AND state = 'RUNNING' AND fixture_id = 'sample-pdf'
                      AND fencing_token = ? AND fencing_token > 0
                    FOR UPDATE
                )
                UPDATE jobs AS job SET state = 'SUCCEEDED', page_count = ?, lease_expires_at = NULL
                FROM owned
                WHERE job.id = owned.id AND owned.lease_expires_at > clock_timestamp()
                """).params(tenant, id, fencingToken, pageCount).update() == 1;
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
