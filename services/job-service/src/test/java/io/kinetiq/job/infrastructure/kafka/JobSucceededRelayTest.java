package io.kinetiq.job.infrastructure.kafka;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.errors.TimeoutException;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.jdbc.datasource.DriverManagerDataSource;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

@Testcontainers
@Timeout(20)
class JobSucceededRelayTest {
    @Container
    final PostgreSQLContainer db = new PostgreSQLContainer("postgres:16");

    private final SimpleMeterRegistry registry = new SimpleMeterRegistry();
    private JdbcClient jdbc;

    @BeforeEach
    void setup() {
        var dataSource = new DriverManagerDataSource(db.getJdbcUrl(), db.getUsername(), db.getPassword());
        Flyway.configure().dataSource(dataSource).load().migrate();
        jdbc = JdbcClient.create(dataSource);
    }

    private UUID enqueue(int sequence) {
        var id = UUID.randomUUID();
        jdbc.sql("""
                WITH completed AS (
                    INSERT INTO jobs (id, tenant_id, idempotency_key, fixture_id, state, page_count, attempts, fencing_token)
                    VALUES (gen_random_uuid(), gen_random_uuid(), 'relay-test', 'sample-pdf', 'SUCCEEDED', 2, 1, 1)
                    RETURNING id
                )
                INSERT INTO job_succeeded_outbox (event_id, job_id, payload, next_attempt_at)
                SELECT ?, id, json_build_object('occurredAt', clock_timestamp()), to_timestamp(?) FROM completed
                """).params(id, sequence).update();
        return id;
    }

    private List<UUID> published() {
        return jdbc.sql("SELECT event_id FROM job_succeeded_outbox WHERE published_at IS NOT NULL")
                .query(UUID.class).list();
    }

    @Test
    void retriesAndRedeliversWhenMarkingPublishedFails() throws Exception {
        UUID eventId = enqueue(1);
        var sent = new ArrayList<JobSucceededRelay.Pending>();
        var failFirstMark = new AtomicBoolean(true);
        var relay = new JobSucceededRelay(jdbc, registry, "unused", 16) {
            @Override
            Future<RecordMetadata> send(Pending event) {
                sent.add(event);
                return CompletableFuture.completedFuture(null);
            }

            @Override
            void markPublished(List<UUID> ids) {
                if (failFirstMark.compareAndSet(true, false)) {
                    throw new DataAccessResourceFailureException("Simulated mark failure");
                }
                super.markPublished(ids);
            }
        };

        relay.publishPending();
        assertThat(published()).isEmpty();
        assertThat(registry.get("kinetiq.publication.failures").counter().count()).isOne();
        assertThat(jdbc.sql("SELECT failed_attempts FROM job_succeeded_outbox").query(Integer.class).single()).isOne();
        jdbc.sql("UPDATE job_succeeded_outbox SET next_attempt_at = clock_timestamp()").update();
        relay.publishPending();
        assertThat(sent).hasSize(2);
        assertThat(sent.getFirst().eventId()).isEqualTo(eventId);
        assertThat(sent.getLast().payload()).isEqualTo(sent.getFirst().payload());
        assertThat(published()).containsExactly(eventId);
        assertThat(registry.get("kinetiq.publication.retries").counter().count()).isOne();
    }

    @Test
    void boundsOutstandingSendsAndMarksOnlyAcknowledgedRows() throws Exception {
        var first = enqueue(1);
        var second = enqueue(2);
        var third = enqueue(3);
        var last = enqueue(4);
        var acks = new ArrayList<CompletableFuture<RecordMetadata>>();
        var relay = new JobSucceededRelay(jdbc, registry, "unused", 3) {
            @Override
            Future<RecordMetadata> send(Pending event) {
                var ack = new CompletableFuture<RecordMetadata>().orTimeout(3, TimeUnit.SECONDS);
                acks.add(ack);
                if (acks.size() == 3) {
                    assertThat(published()).isEmpty();
                    ack.complete(null);
                    acks.get(1).completeExceptionally(new TimeoutException());
                    acks.getFirst().complete(null);
                }
                return ack;
            }
        };
        relay.publishPending();
        assertThat(acks).hasSize(3);
        assertThat(published()).containsExactlyInAnyOrder(first, third);
        assertThat(jdbc.sql("SELECT event_id FROM job_succeeded_outbox WHERE failed_attempts = 1")
                .query(UUID.class).single()).isEqualTo(second);
        assertThat(jdbc.sql("SELECT failed_attempts FROM job_succeeded_outbox WHERE event_id = ?")
                .param(last).query(Integer.class).single()).isZero();
    }

    @Test
    void immediateSendFailureLeavesTheRestOfTheBatchUntouched() throws Exception {
        var first = enqueue(1);
        enqueue(2);
        var relay = new JobSucceededRelay(jdbc, registry, "unused", 2) {
            @Override
            Future<RecordMetadata> send(Pending event) {
                return CompletableFuture.failedFuture(new TimeoutException());
            }
        };
        relay.publishPending();
        assertThat(published()).isEmpty();
        assertThat(jdbc.sql("SELECT event_id FROM job_succeeded_outbox WHERE next_attempt_at > now()")
                .query(UUID.class).single()).isEqualTo(first);
    }

    @Test
    void shutdownFinishesAnOutstandingSendWithoutClaimingAnotherBatch() throws Exception {
        var first = enqueue(1);
        enqueue(2);
        var started = new CountDownLatch(1);
        var ack = new CompletableFuture<RecordMetadata>();
        var relay = new JobSucceededRelay(jdbc, registry, "unused", 1) {
            @Override
            Future<RecordMetadata> send(Pending event) {
                started.countDown();
                return ack;
            }
        };
        relay.start();
        try {
            assertThat(started.await(5, TimeUnit.SECONDS)).isTrue();
        } finally {
            CompletableFuture.delayedExecutor(200, TimeUnit.MILLISECONDS).execute(() -> ack.complete(null));
            relay.close();
        }
        assertThat(published()).containsExactly(first);
    }

    @Test
    void rejectsUnboundedOrEmptyBatches() {
        for (int size : List.of(0, -1, 513)) {
            assertThatIllegalArgumentException().isThrownBy(() -> new JobSucceededRelay(jdbc, registry, "unused", size));
        }
    }
}
