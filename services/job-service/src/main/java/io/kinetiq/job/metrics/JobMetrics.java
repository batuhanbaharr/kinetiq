package io.kinetiq.job.metrics;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

import io.kinetiq.job.domain.ClaimResult;
import io.kinetiq.job.domain.Completion;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.MultiGauge;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

@Component
public class JobMetrics {
    private final JdbcClient jdbc;
    private final Counter submitted, succeeded, failed, retried, expired, repeated, rejected;
    private final Timer wait;
    private final Counter rejectedSubmissions;
    private final MultiGauge capacity, active;

    private record Queue(String fixtureId, int maxActive, long used) {}
    private record Snapshot(double queued, double running, double pending, double oldest,
                            double retryWait, double transactions, double blocked) {}

    private static final Snapshot UNKNOWN = new Snapshot(Double.NaN, Double.NaN, Double.NaN, Double.NaN,
            Double.NaN, Double.NaN, Double.NaN);
    private volatile Snapshot snapshot = UNKNOWN;

    public JobMetrics(JdbcClient jdbc, MeterRegistry registry) {
        this.jdbc = jdbc;
        rejectedSubmissions = registry.counter("kinetiq.jobs.rejected");
        capacity = MultiGauge.builder("kinetiq.jobs.capacity").register(registry);
        active = MultiGauge.builder("kinetiq.jobs.active").register(registry);
        submitted = registry.counter("kinetiq.jobs.submitted");
        succeeded = registry.counter("kinetiq.jobs.succeeded");
        failed = registry.counter("kinetiq.jobs.failed");
        retried = registry.counter("kinetiq.jobs.retried");
        expired = registry.counter("kinetiq.leases.expired");
        repeated = registry.counter("kinetiq.completions.repeated");
        rejected = registry.counter("kinetiq.completions.rejected");
        wait = Timer.builder("kinetiq.queue.wait").publishPercentileHistogram()
                .maximumExpectedValue(Duration.ofMinutes(5)).register(registry);
        Gauge.builder("kinetiq.jobs.retry.wait", this, m -> m.snapshot.retryWait()).register(registry);
        Gauge.builder("kinetiq.db.blocked", this, m -> m.snapshot.blocked()).register(registry);
        registry.more().counter("kinetiq.db.transactions", Tags.empty(), this, m -> m.snapshot.transactions());
        Gauge.builder("kinetiq.jobs.queued", this, m -> m.snapshot.queued()).register(registry);
        Gauge.builder("kinetiq.jobs.running", this, m -> m.snapshot.running()).register(registry);
        Gauge.builder("kinetiq.outbox.pending", this, m -> m.snapshot.pending()).register(registry);
        Gauge.builder("kinetiq.outbox.oldest.seconds", this, m -> m.snapshot.oldest()).register(registry);
    }

    @Scheduled(fixedDelay = 5000)
    void sample() {
        try {
            snapshot = jdbc.sql("""
                    SELECT (SELECT count(*) FROM jobs WHERE state = 'QUEUED') AS queued,
                           (SELECT count(*) FROM jobs WHERE state = 'RUNNING') AS running,
                           (SELECT count(*) FROM jobs WHERE state = 'RETRY_WAIT') AS retry_wait,
                           (SELECT xact_commit + xact_rollback FROM pg_stat_database
                            WHERE datname = current_database()) AS transactions,
                           (SELECT count(*) FROM pg_stat_activity
                            WHERE datname = current_database() AND wait_event_type = 'Lock') AS blocked,
                           count(*) AS pending,
                           coalesce(extract(epoch FROM statement_timestamp() -
                               min((payload->>'occurredAt')::timestamptz)), 0) AS oldest
                    FROM job_succeeded_outbox WHERE published_at IS NULL
                    """).query(Snapshot.class).single();
            var queues = jdbc.sql("""
                    SELECT c.fixture_id, c.max_active, count(j.fixture_id) AS used
                    FROM job_capacity c LEFT JOIN jobs j ON j.fixture_id = c.fixture_id
                        AND j.state IN ('QUEUED', 'RUNNING', 'RETRY_WAIT')
                    GROUP BY c.fixture_id
                    """).query(Queue.class).list();
            capacity.register(queues.stream().map(q -> MultiGauge.Row.of(
                    Tags.of("fixture", q.fixtureId()), q.maxActive())).toList(), true);
            active.register(queues.stream().map(q -> MultiGauge.Row.of(
                    Tags.of("fixture", q.fixtureId()), q.used())).toList(), true);
        } catch (DataAccessException failure) {
            capacity.register(List.of());
            active.register(List.of());
            snapshot = UNKNOWN;
            throw failure;
        }
    }

    public void rejectedSubmission() {
        rejectedSubmissions.increment();
    }

    public void submitted() {
        submitted.increment();
    }

    public void recordClaim(ClaimResult result) {
        if (result.expiredLeases() > 0) {
            expired.increment(result.expiredLeases());
        }
        if (result.expiredFailures() > 0) {
            failed.increment(result.expiredFailures());
        }
        if (result.claim().isPresent()) {
            if (result.attempts() > 1) {
                retried.increment();
            } else if (result.queueWaitMicros() != null && result.queueWaitMicros() >= 0) {
                wait.record(result.queueWaitMicros(), TimeUnit.MICROSECONDS);
            }
        }
    }

    public void failed() {
        failed.increment();
    }

    public void completed(Completion result) {
        switch (result) {
            case ACCEPTED -> succeeded.increment();
            case ALREADY_ACCEPTED -> repeated.increment();
            case NOT_APPLIED -> rejected.increment();
        }
    }
}
