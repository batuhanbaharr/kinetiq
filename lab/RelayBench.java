package io.kinetiq.job.infrastructure.kafka;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.springframework.jdbc.core.simple.JdbcClient;

// Lab only. Keep the SQL batch constant while imposing smaller waves of Kafka sends.
public class RelayBench extends JobSucceededRelay {
    private final int window;
    private final boolean fixed;
    private final List<Future<RecordMetadata>> wave = new ArrayList<>();

    RelayBench(JdbcClient jdbc, int batch, int window, boolean fixed) {
        super(jdbc, new SimpleMeterRegistry(), "127.0.0.1:29092", batch);
        this.window = window;
        this.fixed = fixed;
    }

    @Override
    Future<RecordMetadata> send(Pending event) {
        var ack = super.send(event);
        wave.add(ack);
        if (wave.size() == window) {
            try {
                for (var pending : wave) {
                    pending.get(15, TimeUnit.SECONDS);
                }
                wave.clear();
            } catch (Exception failure) {
                throw new IllegalStateException(failure);
            }
        }
        return ack;
    }

    @Override
    void publishPending() throws InterruptedException {
        super.publishPending();
        if (fixed) {
            Thread.sleep(1000);
        }
    }

    public static void main(String[] args) throws Exception {
        try (var db = new HikariDataSource()) {
            db.setJdbcUrl("jdbc:postgresql://127.0.0.1:25432/kinetiq");
            db.setUsername("kinetiq");
            db.setPassword(System.getenv("KINETIQ_DB_PASSWORD"));
            var jdbc = JdbcClient.create(db);
            trial(jdbc, 64, 64, true);
            for (int window : List.of(1, 4, 16, 64)) {
                trial(jdbc, 64, window, false);
            }
            for (int size : List.of(8, 16, 32, 128)) {
                trial(jdbc, size, size, false);
            }
        }
    }

    private static void trial(JdbcClient jdbc, int batch, int window, boolean fixed) throws Exception {
        var relay = new RelayBench(jdbc, batch, window, fixed);
        relay.start();
        try {
            for (int repeat = 0; repeat <= 3; repeat++) {
                int count = repeat == 0 ? 128 : 512;
                var prefix = UUID.randomUUID().toString();
                jdbc.sql("""
                        WITH jobs_added AS (
                            INSERT INTO jobs (id, tenant_id, idempotency_key, fixture_id, state, page_count, attempts, fencing_token)
                            SELECT gen_random_uuid(), ?, ? || i, 'sample-pdf', 'SUCCEEDED', 2, 1, 1
                            FROM generate_series(1, ?) i
                            RETURNING id, tenant_id, gen_random_uuid() AS event_id
                        )
                        INSERT INTO job_succeeded_outbox (event_id, job_id, payload)
                        SELECT event_id, id, json_build_object('eventId', event_id, 'eventType', 'JobSucceeded',
                            'schemaVersion', 1, 'jobId', id, 'tenantId', tenant_id, 'occurredAt', clock_timestamp(),
                            'pageCount', 2) FROM jobs_added
                        """).params(UUID.fromString(System.getenv("KINETIQ_TENANT_ID")), prefix, count).update();
                long deadline = System.currentTimeMillis() + 30000;
                while (jdbc.sql("SELECT EXISTS (SELECT FROM job_succeeded_outbox WHERE published_at IS NULL)")
                        .query(Boolean.class).single()) {
                    if (System.currentTimeMillis() > deadline) {
                        throw new IllegalStateException("Relay stalled");
                    }
                    Thread.sleep(25);
                }
                // Exclude the first batch and idle wake-up. Measure from first marker to last.
                var elapsed = jdbc.sql("""
                        SELECT extract(epoch FROM max(published_at)-min(published_at))*1000
                        FROM jobs JOIN job_succeeded_outbox ON job_id=id
                        WHERE idempotency_key LIKE ?
                        HAVING count(published_at)=? AND sum(failed_attempts)=0
                        """).params(prefix + "%", count).query(Double.class).single();
                System.out.printf(java.util.Locale.ROOT, "RESULT,%s,%d,%d,%d,%d,%.3f%n",
                        fixed ? "fixed" : "adaptive", batch, window, repeat, count, elapsed);
            }
        } finally {
            relay.close();
        }
    }
}
