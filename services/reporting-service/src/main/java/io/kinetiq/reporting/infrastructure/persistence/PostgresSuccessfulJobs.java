package io.kinetiq.reporting.infrastructure.persistence;

import java.util.UUID;

import io.kinetiq.reporting.projection.JobSuccess;
import io.kinetiq.reporting.projection.SuccessfulJobs;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Repository
class PostgresSuccessfulJobs implements SuccessfulJobs {
    private final JdbcClient jdbc;
    private final Counter queries;

    PostgresSuccessfulJobs(JdbcClient jdbc, MeterRegistry meters) {
        queries = meters.counter("kinetiq.summary.queries");
        this.jdbc = jdbc;
    }

    @Override
    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean record(JobSuccess success) {
        int inserted = jdbc.sql("""
                INSERT INTO successful_jobs (event_id, job_id, tenant_id, occurred_at, page_count)
                VALUES (:eventId, :jobId, :tenantId, :occurredAt, :pageCount)
                ON CONFLICT DO NOTHING
                """).paramSource(success).update();
        if (inserted == 1) {
            return true;
        }

        // A fresh READ COMMITTED snapshot includes a concurrent winner of either unique index.
        boolean replay = jdbc.sql("""
                SELECT EXISTS (
                    SELECT FROM successful_jobs
                    WHERE event_id = :eventId AND job_id = :jobId AND tenant_id = :tenantId
                      AND occurred_at = :occurredAt AND page_count = :pageCount
                )
                """).paramSource(success).query(Boolean.class).single();
        if (!replay) {
            throw new IllegalStateException("Conflicting JobSucceeded identity");
        }
        return false;
    }

    @Override
    public Summary summarize(UUID tenant) {
        queries.increment();
        return jdbc.sql("""
                SELECT count(*) AS completed_jobs, coalesce(sum(page_count), 0) AS total_pages
                FROM successful_jobs WHERE tenant_id = ?
                """).param(tenant).query(Summary.class).single();
    }
}
