package io.kinetiq.reporting.infrastructure.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.context.event.EventListener;
import org.springframework.dao.DataAccessException;
import org.springframework.stereotype.Component;
import org.springframework.transaction.TransactionException;

@Component
@ConditionalOnProperty(name = "kinetiq.consumer.enabled", havingValue = "true", matchIfMissing = true)
class ReportingConsumer implements HealthIndicator {
    private static final Logger LOG = LoggerFactory.getLogger(ReportingConsumer.class);
    static final String TOPIC = "kinetiq.jobs.v1";
    static final String GROUP = "kinetiq-reporting-v1";

    private final Counter processingFailures;
    private volatile double lag = Double.NaN;
    private int retrySeconds = 1;
    private final JobSucceededListener listener;
    private final String bootstrap;
    private final CountDownLatch stopping = new CountDownLatch(1);
    private final Thread thread = Thread.ofPlatform().name("reporting-consumer").unstarted(this::run);

    ReportingConsumer(JobSucceededListener listener, MeterRegistry registry,
                      @Value("${kinetiq.kafka.bootstrap-servers}") String bootstrap) {
        processingFailures = registry.counter("kinetiq.consumer.processing.failures");
        registry.gauge("kinetiq.consumer.alive", this, c -> c.thread.isAlive() ? 1 : 0);
        registry.gauge("kinetiq.consumer.lag", this, c -> c.lag);
        this.listener = listener;
        this.bootstrap = bootstrap;
    }

    @EventListener(ApplicationReadyEvent.class)
    void start() {
        thread.start();
    }

    private void run() {
        while (stopping.getCount() != 0) {
            try {
                consume();
            } catch (KafkaException | DataAccessException | TransactionException failure) {
                LOG.warn("Rejoining {} in {}s ({})", GROUP, retrySeconds, failure.getClass().getSimpleName());
                try {
                    stopping.await(retrySeconds, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
                retrySeconds = Math.min(30, retrySeconds * 2);
            } catch (RuntimeException failure) {
                LOG.error("Stopping {}. Investigate before restart ({})", GROUP, failure.getClass().getSimpleName());
                return;
            }
        }
    }

    private void consume() {
        var consumer = new KafkaConsumer<>(Map.of(
                "bootstrap.servers", bootstrap, "group.id", GROUP,
                "allow.auto.create.topics", false, "auto.offset.reset", "earliest",
                "enable.auto.commit", false, "max.poll.records", 1
        ), new StringDeserializer(), new StringDeserializer());
        try {
            consumer.subscribe(List.of(TOPIC));
            while (stopping.getCount() != 0) {
                for (var record : consumer.poll(Duration.ofMillis(500))) {
                    process(consumer, record);
                }
                lag = assignedLag(consumer);
            }
        } finally {
            lag = Double.NaN;
            consumer.close(CloseOptions.timeout(Duration.ofSeconds(3)));
        }
    }

    private static double assignedLag(KafkaConsumer<String, String> consumer) {
        var partitions = consumer.assignment();
        double total = 0;
        for (var partition : partitions) {
            var remaining = consumer.currentLag(partition);
            if (remaining.isEmpty()) {
                return Double.NaN;
            }
            total += remaining.getAsLong();
        }
        return partitions.isEmpty() ? Double.NaN : total;
    }

    private void process(KafkaConsumer<String, String> consumer, ConsumerRecord<String, String> record) {
        var partition = new TopicPartition(record.topic(), record.partition());
        try {
            listener.onRecord(record);
            var next = new OffsetAndMetadata(record.offset() + 1);
            consumer.commitSync(Map.of(partition, next), Duration.ofSeconds(5));
            retrySeconds = 1;
        } catch (RuntimeException failure) {
            processingFailures.increment();
            LOG.error("Processing {} offset {} failed ({})", partition, record.offset(),
                    failure.getClass().getSimpleName());
            throw failure;
        }
    }

    @Override
    public Health health() {
        return thread.isAlive() ? Health.up().build() : Health.down().build();
    }

    @PreDestroy
    void stop() throws InterruptedException {
        stopping.countDown();
        if (!thread.join(Duration.ofSeconds(25))) {
            LOG.warn("Reporting consumer still closing");
        }
    }
}
