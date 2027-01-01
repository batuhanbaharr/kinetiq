package io.kinetiq.job.infrastructure.kafka;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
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
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.stereotype.Component;

/** Enable on one Job Service instance per database. No transaction spans a send. */
@Component
@ConditionalOnProperty(name = "kinetiq.relay.enabled", havingValue = "true")
class JobSucceededRelay {
    private static final Logger LOG = LoggerFactory.getLogger(JobSucceededRelay.class);
    private static final String TOPIC = "kinetiq.jobs.v1";

    record Pending(UUID eventId, UUID jobId, String payload, int failedAttempts) {}

    private final JdbcClient jdbc;
    private final String bootstrapServers;
    private final int batchSize;
    private final Counter empty, failures, retries;
    private final Timer publication, acknowledgment, batchTime;
    private final DistributionSummary batchSizes;
    private final AtomicInteger inFlight;
    private final CountDownLatch stopping = new CountDownLatch(1);
    private final Thread thread = Thread.ofPlatform().name("outbox-relay").unstarted(this::run);
    private KafkaProducer<String, String> producer;
    private int delayMs;

    JobSucceededRelay(JdbcClient jdbc, MeterRegistry registry,
                      @Value("${kinetiq.kafka.bootstrap-servers}") String bootstrapServers,
                      @Value("${kinetiq.relay.batch-size:64}") int batchSize) {
        if (batchSize < 1 || batchSize > 512) {
            throw new IllegalArgumentException("Expected relay batch size between 1 and 512");
        }
        this.jdbc = jdbc;
        this.bootstrapServers = bootstrapServers;
        this.batchSize = batchSize;
        registry.gauge("kinetiq.outbox.alive", thread, t -> t.isAlive() ? 1 : 0);
        empty = registry.counter("kinetiq.outbox.empty");
        failures = registry.counter("kinetiq.publication.failures");
        retries = registry.counter("kinetiq.publication.retries");
        inFlight = registry.gauge("kinetiq.outbox.inflight", new AtomicInteger());
        batchSizes = registry.summary("kinetiq.outbox.batch.size");
        batchTime = registry.timer("kinetiq.outbox.batch");
        publication = Timer.builder("kinetiq.publication.delay").publishPercentileHistogram()
                .maximumExpectedValue(Duration.ofMinutes(5)).register(registry);
        acknowledgment = Timer.builder("kinetiq.kafka.ack").publishPercentileHistogram().register(registry);
    }

    @EventListener(ApplicationReadyEvent.class)
    void start() {
        LOG.info("Starting outbox relay with up to {} events in flight", batchSize);
        thread.start();
    }

    private void run() {
        try {
            while (!stopping.await(delayMs, TimeUnit.MILLISECONDS)) {
                try {
                    publishPending();
                } catch (DataAccessException failure) {
                    // A marker may have committed. Re-read only outstanding rows after recovery.
                    delayMs = 1000;
                    LOG.warn("Outbox database operation failed ({})", failure.getClass().getSimpleName());
                }
            }
        } catch (InterruptedException | InterruptException interrupted) {
            Thread.currentThread().interrupt();
        } catch (RuntimeException failure) {
            LOG.error("Outbox relay stopped ({})", failure.getClass().getSimpleName());
        } finally {
            if (producer != null) {
                producer.close(Duration.ofSeconds(3));
            }
        }
    }

    void publishPending() throws InterruptedException {
        var batch = jdbc.sql("""
                SELECT event_id, job_id, payload::text AS payload, failed_attempts
                FROM job_succeeded_outbox
                WHERE published_at IS NULL AND next_attempt_at <= statement_timestamp()
                ORDER BY next_attempt_at, event_id
                LIMIT ?
                """).param(batchSize).query(Pending.class).list();
        if (batch.isEmpty()) {
            empty.increment();
            delayMs = Math.clamp(delayMs * 2, 50, 1000);
            return;
        }

        var sample = Timer.start();
        try {
            publish(batch);
        } finally {
            sample.stop(batchTime);
        }
    }

    private void publish(List<Pending> batch) throws InterruptedException {
        var sends = new ArrayList<Future<RecordMetadata>>(batch.size());
        for (var event : batch) {
            if (stopping.getCount() == 0) {
                break;
            }
            if (event.failedAttempts() > 0) {
                retries.increment();
            }
            var ack = send(event);
            sends.add(ack);
            // Metadata lookup can block for max.block.ms on each send during an outage.
            if (ack.state() == Future.State.FAILED) {
                break;
            }
        }

        var failed = new ArrayList<UUID>();
        var confirmed = new ArrayList<UUID>();
        Throwable cause = null;
        for (int i = 0; i < sends.size(); i++) {
            UUID id = batch.get(i).eventId();
            try {
                sends.get(i).get();
                confirmed.add(id);
            } catch (ExecutionException failure) {
                failed.add(id);
                cause = failure.getCause();
            }
        }

        batchSizes.record(sends.size());
        delayMs = batch.size() == batchSize ? 0 : 50;
        if (!confirmed.isEmpty()) {
            try {
                markPublished(confirmed);
            } catch (DataAccessException failure) {
                failed.addAll(confirmed);
                confirmed.clear();
                cause = failure;
            }
        }
        if (!failed.isEmpty()) {
            delayMs = 1000;
            failures.increment(failed.size());
            LOG.warn("Outbox batch confirmed {}, retrying {} ({})",
                    confirmed.size(), failed.size(), cause.getClass().getSimpleName());
            reschedule(failed);
        }
    }

    private void reschedule(List<UUID> failed) {
        jdbc.sql("""
                UPDATE job_succeeded_outbox
                SET next_attempt_at = clock_timestamp() + interval '1 second'
                        * power(2, least(failed_attempts, 4)) * (1 + random()),
                    failed_attempts = failed_attempts + 1
                WHERE event_id IN (:ids) AND published_at IS NULL
                """).param("ids", failed).update();
    }

    Future<RecordMetadata> send(Pending event) {
        var sample = Timer.start();
        inFlight.incrementAndGet();
        try {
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
            var record = new ProducerRecord<>(TOPIC, event.jobId().toString(), event.payload());
            return producer.send(record, (metadata, error) -> {
                inFlight.decrementAndGet();
                if (error == null) {
                    sample.stop(acknowledgment);
                }
            });
        } catch (InterruptException interrupted) {
            inFlight.decrementAndGet();
            throw interrupted;
        } catch (KafkaException failure) {
            inFlight.decrementAndGet();
            return CompletableFuture.failedFuture(failure);
        }
    }

    void markPublished(List<UUID> ids) {
        var delays = jdbc.sql("""
                UPDATE job_succeeded_outbox SET published_at = clock_timestamp()
                WHERE event_id IN (:ids) AND published_at IS NULL
                RETURNING (extract(epoch FROM published_at - (payload->>'occurredAt')::timestamptz) * 1000)::bigint
                """).param("ids", ids).query(Long.class).list();
        for (long delay : delays) {
            publication.record(delay, TimeUnit.MILLISECONDS);
        }
    }

    @PreDestroy
    void close() throws InterruptedException {
        stopping.countDown();
        if (!thread.join(Duration.ofSeconds(18))) {
            LOG.warn("Interrupting outbox relay, unmarked events will be replayed");
            thread.interrupt();
        }
    }
}
