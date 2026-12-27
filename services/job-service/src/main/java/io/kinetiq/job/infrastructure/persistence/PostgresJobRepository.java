package io.kinetiq.job.infrastructure.persistence;

import java.util.List;
import java.util.Optional;
import java.util.UUID;

import io.kinetiq.job.domain.ClaimResult;
import io.kinetiq.job.domain.Completion;
import io.kinetiq.job.domain.FailureKind;
import io.kinetiq.job.domain.Job;
import io.kinetiq.job.domain.JobClaim;
import io.kinetiq.job.domain.JobRepository;
import io.kinetiq.job.domain.JobStatus;
import io.kinetiq.job.domain.Submission;
import org.springframework.jdbc.core.DataClassRowMapper;
import org.springframework.jdbc.core.RowMapper;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Repository;

@Repository
class PostgresJobRepository implements JobRepository {
    private static final RowMapper<Job> JOB = DataClassRowMapper.newInstance(Job.class);

    private record ClaimedRow(JobClaim claim, int attempts, Long waitMicros) {}

    private final JdbcClient jdbc;

    PostgresJobRepository(JdbcClient jdbc) {
        this.jdbc = jdbc;
    }

    @Override
    public Submission insertOrGet(UUID tenant, String key, String fixtureId) {
        Optional<Job> inserted = jdbc.sql("""
                INSERT INTO jobs (id, tenant_id, idempotency_key, fixture_id)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (tenant_id, idempotency_key) DO NOTHING
                RETURNING id, tenant_id, fixture_id, state AS status, page_count, retry_at
                """).params(UUID.randomUUID(), tenant, key, fixtureId).query(JOB).optional();
        if (inserted.isPresent()) {
            return new Submission(inserted.get(), true);
        }

        // Under READ COMMITTED a second statement sees the concurrent winner.
        Job existing = jdbc.sql("""
                SELECT id, tenant_id, fixture_id, state AS status, page_count, retry_at
                FROM jobs WHERE tenant_id = ? AND idempotency_key = ?
                """).params(tenant, key).query(JOB).single();
        return new Submission(existing, false);
    }

    @Override
    public ClaimResult claimNext() {
        return claimNext(false);
    }

    @Override
    public ClaimResult claimNextPdf() {
        return claimNext(true);
    }

    // Reported failures and expired leases share a retry budget. For expired leases,
    // backoff starts at the deadline, even if the next poll comes much later.
    private static final String APPLY_FAILURE = """
            UPDATE jobs AS job
            SET state = CASE WHEN failures.retryable AND job.attempts < 3 THEN 'RETRY_WAIT' ELSE 'FAILED' END,
                retry_at = CASE WHEN failures.retryable AND job.attempts < 3 THEN
                    CASE job.attempts
                        WHEN 0 THEN clock_timestamp()
                        WHEN 1 THEN failures.failed_at + interval '2 seconds'
                        WHEN 2 THEN failures.failed_at + interval '4 seconds'
                    END
                END,
                lease_expires_at = NULL
            FROM failures WHERE job.id = failures.id
            RETURNING job.state
            """;

    private ClaimResult claimNext(boolean pdfOnly) {
        List<String> expired = jdbc.sql("""
                WITH failures AS (
                    SELECT id, lease_expires_at AS failed_at, true AS retryable FROM jobs
                    WHERE state = 'RUNNING' AND lease_expires_at <= statement_timestamp()
                      AND (NOT ? OR fixture_id = 'sample-pdf')
                    ORDER BY lease_expires_at, id
                    LIMIT 32
                    FOR UPDATE SKIP LOCKED
                )
                """ + APPLY_FAILURE).param(pdfOnly).query(String.class).list();
        int expiredFailures = (int) expired.stream().filter("FAILED"::equals).count();

        Optional<ClaimedRow> claimed = jdbc.sql("""
                WITH candidate AS (
                    SELECT id FROM jobs
                    WHERE (state = 'QUEUED'
                           OR (state = 'RETRY_WAIT' AND retry_at <= statement_timestamp()))
                      AND attempts < 3
                      AND (NOT ? OR fixture_id = 'sample-pdf')
                    ORDER BY id
                    LIMIT 1
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE jobs AS job
                SET state = 'RUNNING',
                    attempts = job.attempts + 1,
                    retry_at = NULL,
                    fencing_token = job.fencing_token + 1,
                    lease_expires_at = clock_timestamp() + interval '1 minute'
                FROM candidate
                WHERE job.id = candidate.id
                RETURNING job.id, job.tenant_id, job.fixture_id, job.state AS status, job.page_count,
                          job.retry_at, job.fencing_token, job.attempts,
                          (extract(epoch FROM clock_timestamp() - job.submitted_at) * 1000000)::bigint AS wait_us
                """).param(pdfOnly)
                .query((rs, row) -> new ClaimedRow(
                        new JobClaim(JOB.mapRow(rs, row), rs.getLong("fencing_token")),
                        rs.getInt("attempts"),
                        rs.getObject("wait_us", Long.class)))
                .optional();

        if (claimed.isEmpty()) {
            return ClaimResult.empty(expired.size(), expiredFailures);
        }
        ClaimedRow row = claimed.get();
        return new ClaimResult(Optional.of(row.claim()), expired.size(), expiredFailures, row.attempts(), row.waitMicros());
    }

    // Check expiry after locking the row because the lease can expire during the wait.
    private static final String OWNED_PDF = """
            WITH owned AS (
                SELECT id, lease_expires_at FROM jobs
                WHERE tenant_id = ? AND id = ? AND state = 'RUNNING' AND fixture_id = 'sample-pdf'
                  AND fencing_token = ? AND fencing_token > 0
                FOR UPDATE
            )
            """;

    @Override
    public boolean renewPdf(UUID tenant, UUID id, long fencingToken) {
        return jdbc.sql(OWNED_PDF + """
                UPDATE jobs AS job
                SET lease_expires_at = greatest(owned.lease_expires_at, clock_timestamp() + interval '1 minute')
                FROM owned
                WHERE job.id = owned.id AND owned.lease_expires_at > clock_timestamp()
                """).params(tenant, id, fencingToken).update() == 1;
    }

    @Override
    public Optional<JobStatus> failPdf(UUID tenant, UUID id, long fencingToken, FailureKind kind) {
        List<String> states = jdbc.sql(OWNED_PDF + """
                , failures AS (
                    SELECT id, clock_timestamp() AS failed_at, ? AS retryable FROM owned
                    WHERE lease_expires_at > clock_timestamp()
                )
                """ + APPLY_FAILURE).params(tenant, id, fencingToken, kind == FailureKind.RETRYABLE)
                .query(String.class).list();
        return states.isEmpty() ? Optional.empty() : Optional.of(JobStatus.valueOf(states.getFirst()));
    }

    @Override
    public Completion completePdf(UUID tenant, UUID id, long fencingToken, int pageCount) {
        int enqueued = jdbc.sql(OWNED_PDF + """
                , completed AS (
                    UPDATE jobs AS job SET state = 'SUCCEEDED', page_count = ?, lease_expires_at = NULL
                    FROM owned
                    WHERE job.id = owned.id AND owned.lease_expires_at > clock_timestamp()
                    RETURNING gen_random_uuid() AS event_id, job.id, job.tenant_id, job.page_count,
                              clock_timestamp() AS occurred_at
                )
                INSERT INTO job_succeeded_outbox (event_id, job_id, payload)
                SELECT event_id, id, json_build_object(
                    'eventId', event_id, 'eventType', 'JobSucceeded', 'schemaVersion', 1,
                    'jobId', id, 'tenantId', tenant_id, 'occurredAt', occurred_at, 'pageCount', page_count
                )
                FROM completed
                """).params(tenant, id, fencingToken, pageCount).update();
        if (enqueued == 1) {
            return Completion.ACCEPTED;
        }

        // A concurrent completion may have committed while we waited. Take a new snapshot.
        boolean confirmed = jdbc.sql("""
                SELECT EXISTS (
                    SELECT FROM jobs
                    WHERE tenant_id = ? AND id = ? AND fixture_id = 'sample-pdf'
                      AND state = 'SUCCEEDED' AND fencing_token = ? AND page_count = ?
                )
                """).params(tenant, id, fencingToken, pageCount).query(Boolean.class).single();
        return confirmed ? Completion.ALREADY_ACCEPTED : Completion.NOT_APPLIED;
    }

    @Override
    public Optional<Job> find(UUID tenant, UUID id) {
        return jdbc.sql("""
                SELECT id, tenant_id, fixture_id, state AS status, page_count, retry_at
                FROM jobs WHERE tenant_id = ? AND id = ?
                """)
                .params(tenant, id).query(JOB).optional();
    }
}
