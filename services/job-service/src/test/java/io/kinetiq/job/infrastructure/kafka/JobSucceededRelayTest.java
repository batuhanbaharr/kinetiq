package io.kinetiq.job.infrastructure.kafka;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import static org.assertj.core.api.Assertions.assertThat;

@Testcontainers
class JobSucceededRelayTest {
    @Container
    final PostgreSQLContainer db = new PostgreSQLContainer("postgres:16");

    private JdbcClient jdbc;

    @BeforeEach
    void setup() {
        var dataSource = new DriverManagerDataSource(db.getJdbcUrl(), db.getUsername(), db.getPassword());
        Flyway.configure().dataSource(dataSource).load().migrate();
        jdbc = JdbcClient.create(dataSource);
    }

    @Test
    void retriesAndRedeliversWhenMarkingPublishedFails() {
        UUID jobId = UUID.randomUUID();
        UUID eventId = UUID.randomUUID();
        UUID tenantId = UUID.randomUUID();
        jdbc.sql("""
                INSERT INTO jobs (id, tenant_id, idempotency_key, fixture_id, state, page_count, attempts, fencing_token)
                VALUES (?, ?, 'relay-test', 'sample-pdf', 'SUCCEEDED', 2, 1, 1)
                """).params(jobId, tenantId).update();
        jdbc.sql("""
                INSERT INTO job_succeeded_outbox (event_id, job_id, payload)
                VALUES (?, ?, '{"eventType":"JobSucceeded"}'::json)
                """).params(eventId, jobId).update();

        var sent = new ArrayList<JobSucceededRelay.Pending>();
        var failFirstMark = new AtomicBoolean(true);
        var registry = new SimpleMeterRegistry();
        var relay = new JobSucceededRelay(jdbc, registry, "127.0.0.1:9092") {
            @Override
            RecordMetadata send(Pending event) {
                sent.add(event);
                return null;
            }

            @Override
            void markPublished(UUID id) {
                if (failFirstMark.compareAndSet(true, false)) {
                    throw new DataAccessResourceFailureException("Simulated mark failure");
                }
                super.markPublished(id);
            }
        };

        relay.publishPending();
        assertThat(sent).hasSize(1);
        assertThat(registry.get("kinetiq.publication.failures").counter().count()).isOne();
        assertThat(jdbc.sql("SELECT failed_attempts FROM job_succeeded_outbox WHERE event_id = ?")
                .param(eventId).query(Integer.class).single()).isEqualTo(1);
        assertThat(jdbc.sql("SELECT published_at IS NULL FROM job_succeeded_outbox WHERE event_id = ?")
                .param(eventId).query(Boolean.class).single()).isTrue();

        jdbc.sql("UPDATE job_succeeded_outbox SET next_attempt_at = clock_timestamp() WHERE event_id = ?")
                .param(eventId).update();

        relay.publishPending();
        assertThat(sent).hasSize(2);
        assertThat(sent.get(0).eventId()).isEqualTo(eventId);
        assertThat(sent.get(1).eventId()).isEqualTo(eventId);
        assertThat(jdbc.sql("SELECT published_at IS NOT NULL FROM job_succeeded_outbox WHERE event_id = ?")
                .param(eventId).query(Boolean.class).single()).isTrue();
    }
}
