package io.kinetiq.reporting.infrastructure.kafka;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import io.kinetiq.reporting.ReportingServiceApplication;
import io.kinetiq.reporting.projection.JobSuccess;
import io.kinetiq.reporting.projection.SuccessfulJobs;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.*;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.health.contributor.Status;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.dao.DataAccessResourceFailureException;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;

import static io.kinetiq.reporting.infrastructure.kafka.ReportingConsumer.GROUP;
import static io.kinetiq.reporting.infrastructure.kafka.ReportingConsumer.TOPIC;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@Timeout(90)
class ReportingConsumerTest {
    private static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);
    private final UUID tenant = UUID.randomUUID();
    private final LinkedBlockingQueue<Long> attempts = new LinkedBlockingQueue<>();
    private final AtomicBoolean failDatabase = new AtomicBoolean();

    @Container
    final PostgreSQLContainer db = new PostgreSQLContainer("postgres:16");
    @Container
    final KafkaContainer kafka = new KafkaContainer("apache/kafka:4.4.0");

    private ConfigurableApplicationContext app;
    private SuccessfulJobs jobs;
    private Admin admin;
    private KafkaProducer<String, String> producer;
    private ReportingConsumer consumer;

    @BeforeEach
    void start() throws Exception {
        app = new SpringApplicationBuilder(ReportingServiceApplication.class).web(WebApplicationType.NONE)
                .run("--kinetiq.consumer.enabled=false", "--spring.datasource.url=" + db.getJdbcUrl(),
                        "--spring.datasource.username=" + db.getUsername(),
                        "--spring.datasource.password=" + db.getPassword());
        jobs = app.getBean(SuccessfulJobs.class);
        var config = Map.<String, Object>of("bootstrap.servers", kafka.getBootstrapServers());
        admin = Admin.create(config);
        admin.createTopics(List.of(new NewTopic(TOPIC, 3, (short) 1))).all().get(15, TimeUnit.SECONDS);
        producer = new KafkaProducer<>(config, new StringSerializer(), new StringSerializer());
    }

    @AfterEach
    void close() throws InterruptedException {
        if (consumer != null) {
            consumer.stop();
        }
        if (producer != null) {
            producer.close(Duration.ofSeconds(3));
        }
        if (admin != null) {
            admin.close(Duration.ofSeconds(3));
        }
        if (app != null) {
            app.close();
        }
    }

    @Test
    void replaysTheSameOffsetAfterDatabaseCommitThenProcessesANewJob() throws Exception {
        startConsumer(true);
        establishCheckpoint();
        assertEquals(1, send(tenant, 2));
        awaitStopped();
        assertEquals(1L, attempts.remove());
        assertEquals(1, committed());
        assertSummary(1, 2);

        startConsumer(false);
        awaitCommit(2);
        assertEquals(1L, attempts.remove());
        assertSummary(1, 2);

        assertEquals(2, send(tenant, 5));
        awaitCommit(3);
        assertEquals(2L, attempts.remove());
        assertSummary(2, 7);
    }

    @Test
    void retriesAfterDatabaseFailureWithoutSkippingQueuedWork() throws Exception {
        startConsumer(false);
        establishCheckpoint();
        failDatabase.set(true);
        send(tenant, 2);
        send(tenant, 5);
        assertEquals(1L, attempts.poll(20, TimeUnit.SECONDS));
        assertEquals(1L, attempts.poll(20, TimeUnit.SECONDS));
        assertEquals(1, committed());
        assertSummary(0, 0);

        failDatabase.set(false);
        awaitCommit(3);
        assertSummary(2, 7);
    }

    @Test
    void redistributesPartitionsWhenASecondMemberJoinsAndTheFirstLeaves() throws Exception {
        startConsumer(false);
        establishCheckpoint();
        var second = new ReportingConsumer(new JobSucceededListener(jobs, app.getBean(MeterRegistry.class)),
                app.getBean(MeterRegistry.class), kafka.getBootstrapServers());
        second.start();
        try {
            awaitAssignments(List.of(1, 2));
            consumer.stop();
            awaitAssignments(List.of(3));
            send(tenant, 2);
            awaitCommit(2);
            assertSummary(1, 2);
        } finally {
            second.stop();
        }
    }

    private void awaitAssignments(List<Integer> expected) {
        await("partition counts " + expected).atMost(Duration.ofSeconds(25)).until(() -> {
            var group = admin.describeConsumerGroups(List.of(GROUP)).all().get(5, TimeUnit.SECONDS).get(GROUP);
            return group.members().stream().map(member -> member.assignment().topicPartitions().size())
                    .sorted().toList().equals(expected);
        });
    }

    @Test
    void malformedRecordStopsConsumptionBeforeTheNextOffset() throws Exception {
        startConsumer(false);
        establishCheckpoint();
        producer.send(new ProducerRecord<>(TOPIC, 0, "bad", "{")).get(10, TimeUnit.SECONDS);
        send(tenant, 5);
        awaitStopped();
        assertEquals(1L, attempts.remove());
        assertEquals(1, committed());
        assertSummary(0, 0);
    }

    private void startConsumer(boolean failAfterCommit) {
        SuccessfulJobs guarded = new SuccessfulJobs() {
            @Override
            public boolean record(JobSuccess success) {
                if (failDatabase.get()) {
                    throw new DataAccessResourceFailureException("Simulated database failure");
                }
                return jobs.record(success);
            }

            @Override
            public Summary summarize(UUID tenantId) {
                return jobs.summarize(tenantId);
            }
        };
        var listener = new JobSucceededListener(guarded, app.getBean(MeterRegistry.class)) {
            @Override
            void onRecord(ConsumerRecord<String, String> record) {
                attempts.add(record.offset());
                System.out.printf("Received %s offset=%d key=%s%n", PARTITION, record.offset(), record.key());
                super.onRecord(record);
                if (failAfterCommit && record.offset() == 1) {
                    throw new IllegalStateException("Simulated stop before offset commit");
                }
            }
        };
        consumer = new ReportingConsumer(listener, app.getBean(MeterRegistry.class), kafka.getBootstrapServers());
        consumer.start();
    }

    private void establishCheckpoint() throws Exception {
        assertEquals(0, send(UUID.randomUUID(), 1));
        awaitCommit(1);
        assertEquals(0L, attempts.remove());
        assertSummary(0, 0);
    }

    private long send(UUID tenantId, int pages) throws Exception {
        var key = UUID.randomUUID().toString();
        var value = """
                {"eventId":"%s","eventType":"JobSucceeded","schemaVersion":1,"jobId":"%s",
                 "tenantId":"%s","occurredAt":"2026-12-24T11:00:00Z","pageCount":%d}
                """.formatted(UUID.randomUUID(), key, tenantId, pages);
        return producer.send(new ProducerRecord<>(TOPIC, 0, key, value)).get(10, TimeUnit.SECONDS).offset();
    }

    private long committed() throws Exception {
        var offset = admin.listConsumerGroupOffsets(GROUP).partitionsToOffsetAndMetadata()
                .get(5, TimeUnit.SECONDS).get(PARTITION);
        return offset == null ? -1 : offset.offset();
    }

    private void awaitCommit(long next) {
        await("committed offset " + next).atMost(Duration.ofSeconds(25)).until(() -> committed() == next);
    }

    private void awaitStopped() {
        await("consumer stopped").atMost(Duration.ofSeconds(15))
                .until(() -> Status.DOWN.equals(consumer.health().getStatus()));
    }

    private void assertSummary(long count, long pages) throws Exception {
        var summary = jobs.summarize(tenant);
        System.out.printf("Group %s next=%d %s%n", GROUP, committed(), summary);
        assertEquals(new SuccessfulJobs.Summary(count, pages), summary);
    }
}
