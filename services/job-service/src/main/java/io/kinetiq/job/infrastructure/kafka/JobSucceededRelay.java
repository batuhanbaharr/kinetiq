package io.kinetiq.job.infrastructure.kafka;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.errors.InterruptException;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;

/** Enable on one Job Service instance per database. No transaction spans a send. */
@Component
@ConditionalOnProperty(name = "kinetiq.relay.enabled", havingValue = "true")
class JobSucceededRelay {
    private static final Logger LOG = LoggerFactory.getLogger(JobSucceededRelay.class);
    private static final String TOPIC = "kinetiq.jobs.v1";

    record Pending(UUID eventId, UUID jobId, String payload) {}

    private final JdbcClient jdbc;
    private final String bootstrapServers;
    private final Counter failures;
    private volatile boolean closing;
    private KafkaProducer<String, String> producer;

    JobSucceededRelay(JdbcClient jdbc, MeterRegistry registry,
                      @Value("${kinetiq.kafka.bootstrap-servers}") String bootstrapServers) {
        failures = registry.counter("kinetiq.publication.failures");
        this.jdbc = jdbc;
        this.bootstrapServers = bootstrapServers;
    }

    @Scheduled(fixedDelay = 1000)
    void publishPending() {
        var batch = jdbc.sql("""
                SELECT event_id, job_id, payload::text AS payload
                FROM job_succeeded_outbox
                WHERE published_at IS NULL AND next_attempt_at <= statement_timestamp()
                ORDER BY next_attempt_at, event_id
                LIMIT 16
                """).query(Pending.class).list();

        for (var event : batch) {
            if (closing || Thread.currentThread().isInterrupted()) {
                return;
            }
            RecordMetadata ack = null;
            try {
                ack = send(event);
                markPublished(event.eventId());
            } catch (InterruptedException | InterruptException interrupted) {
                Thread.currentThread().interrupt();
                return;
            } catch (KafkaException | ExecutionException | TimeoutException | DataAccessException failure) {
                failures.increment();
                // PostgreSQL exception messages can include the entire failing row.
                LOG.warn("JobSucceeded {} publication uncertain (ack={}, error={})",
                        event.eventId(), ack, failure.getClass().getSimpleName());
                jdbc.sql("""
                        UPDATE job_succeeded_outbox
                        SET next_attempt_at = clock_timestamp() + interval '10 seconds',
                            failed_attempts = failed_attempts + 1
                        WHERE event_id = ? AND published_at IS NULL
                        """).param(event.eventId()).update();
                return;
            }
        }
    }

    RecordMetadata send(Pending event) throws InterruptedException, ExecutionException, TimeoutException {
        var record = new ProducerRecord<>(TOPIC, event.jobId().toString(), event.payload());
        return producer().send(record).get(12, TimeUnit.SECONDS);
    }

    void markPublished(UUID eventId) {
        jdbc.sql("""
                UPDATE job_succeeded_outbox SET published_at = clock_timestamp()
                WHERE event_id = ? AND published_at IS NULL
                """).param(eventId).update();
    }

    private synchronized KafkaProducer<String, String> producer() throws InterruptedException {
        if (closing) {
            throw new InterruptedException("Closing relay");
        }
        if (producer == null) {
            producer = new KafkaProducer<>(Map.of(
                    ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                    ProducerConfig.ACKS_CONFIG, "all",
                    ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
                    ProducerConfig.MAX_BLOCK_MS_CONFIG, 3000,
                    ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 3000,
                    ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 10000
            ), new StringSerializer(), new StringSerializer());
        }
        return producer;
    }

    @PreDestroy
    synchronized void close() {
        closing = true;
        if (producer != null) {
            producer.close(Duration.ofSeconds(3));
        }
    }
}
