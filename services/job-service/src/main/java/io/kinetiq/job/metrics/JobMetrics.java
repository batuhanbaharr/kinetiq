package io.kinetiq.job.metrics;

import java.time.Duration;
import java.util.concurrent.TimeUnit;

import io.kinetiq.job.domain.ClaimResult;
import io.kinetiq.job.domain.Completion;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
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

    private record Snapshot(double queued, double running, double pending, double oldest) {}

    private static final Snapshot UNKNOWN = new Snapshot(Double.NaN, Double.NaN, Double.NaN, Double.NaN);
    private volatile Snapshot snapshot = UNKNOWN;

    public JobMetrics(JdbcClient jdbc, MeterRegistry registry) {
        this.jdbc = jdbc;
        submitted = registry.counter("kinetiq.jobs.submitted");
        succeeded = registry.counter("kinetiq.jobs.succeeded");
        failed = registry.counter("kinetiq.jobs.failed");
        retried = registry.counter("kinetiq.jobs.retried");
        expired = registry.counter("kinetiq.leases.expired");
        repeated = registry.counter("kinetiq.completions.repeated");
        rejected = registry.counter("kinetiq.completions.rejected");
        wait = Timer.builder("kinetiq.queue.wait").publishPercentileHistogram()
                .maximumExpectedValue(Duration.ofMinutes(5)).register(registry);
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
                           count(*) AS pending,
                           coalesce(extract(epoch FROM statement_timestamp() -
                               min((payload->>'occurredAt')::timestamptz)), 0) AS oldest
                    FROM job_succeeded_outbox WHERE published_at IS NULL
                    """).query(Snapshot.class).single();
        } catch (DataAccessException failure) {
            snapshot = UNKNOWN;
            throw failure;
        }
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
