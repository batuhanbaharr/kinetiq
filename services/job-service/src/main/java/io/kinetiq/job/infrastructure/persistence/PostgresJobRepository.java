package io.kinetiq.job.infrastructure.persistence;

import java.util.Optional;
import java.util.UUID;

import io.kinetiq.job.domain.Job;
import io.kinetiq.job.domain.JobRepository;
import io.kinetiq.job.domain.JobStatus;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class PostgresJobRepository implements JobRepository {
    private static final RowMapper<Job> JOB = (row, index) -> new Job(
            row.getObject("id", UUID.class),
            row.getString("fixture_id"),
            JobStatus.valueOf(row.getString("state")));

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
                RETURNING id, fixture_id, state
                """).params(UUID.randomUUID(), tenant, key, fixtureId).query(JOB).optional();
        if (inserted.isPresent()) {
            return inserted.get();
        }

        // Under READ COMMITTED a second statement sees the concurrent winner.
        return jdbc.sql("""
                SELECT id, fixture_id, state FROM jobs WHERE tenant_id = ? AND idempotency_key = ?
                """).params(tenant, key).query(JOB).single();
    }

    @Override
    public Optional<Job> claimQueued() {
        return jdbc.sql("""
                WITH candidate AS (
                    SELECT id FROM jobs
                    WHERE state = 'QUEUED'
                    ORDER BY id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE jobs AS job
                SET state = 'RUNNING'
                FROM candidate
                WHERE job.id = candidate.id
                RETURNING job.id, job.fixture_id, job.state
                """).query(JOB).optional();
    }

    @Override
    public Optional<Job> find(UUID tenant, UUID id) {
        return jdbc.sql("SELECT id, fixture_id, state FROM jobs WHERE tenant_id = ? AND id = ?")
                .params(tenant, id).query(JOB).optional();
    }
}
