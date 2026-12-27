package io.kinetiq.reporting.infrastructure.kafka;

import java.time.Duration;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.util.UUID;

import io.kinetiq.reporting.projection.JobSuccess;
import io.kinetiq.reporting.projection.SuccessfulJobs;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.cfg.DateTimeFeature;
import tools.jackson.databind.json.JsonMapper;

@Component
class JobSucceededListener {
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES)
            .disable(DateTimeFeature.ADJUST_DATES_TO_CONTEXT_TIME_ZONE)
            .build();

    private record JobSucceededEvent(
            UUID eventId,
            String eventType,
            Integer schemaVersion,
            UUID jobId,
            UUID tenantId,
            OffsetDateTime occurredAt,
            Integer pageCount
    ) {}

    private final SuccessfulJobs jobs;
    private final Counter duplicates;
    private final Timer delay;

    JobSucceededListener(SuccessfulJobs jobs, MeterRegistry registry) {
        this.jobs = jobs;
        this.duplicates = registry.counter("kinetiq.projection.duplicates");
        this.delay = Timer.builder("kinetiq.projection.delay").publishPercentileHistogram()
                .maximumExpectedValue(Duration.ofMinutes(5)).register(registry);
    }

    void onRecord(ConsumerRecord<String, String> record) {
        var success = decode(record.key(), record.value());
        boolean inserted = jobs.record(success);
        if (inserted) {
            var elapsed = Duration.between(success.occurredAt().toInstant(), Instant.now());
            if (!elapsed.isNegative()) {
                delay.record(elapsed);
            }
        } else {
            duplicates.increment();
        }
    }

    static JobSuccess decode(String key, String value) {
        if (value == null) {
            throw new IllegalArgumentException("Unexpected tombstone");
        }
        var event = JSON.readValue(value, JobSucceededEvent.class);
        if (event == null || !"JobSucceeded".equals(event.eventType())
                || !Integer.valueOf(1).equals(event.schemaVersion())) {
            throw new IllegalArgumentException("Expected JobSucceeded v1");
        }
        if (event.eventId() == null || event.jobId() == null || event.tenantId() == null
                || event.occurredAt() == null || event.pageCount() == null || event.pageCount() < 1) {
            throw new IllegalArgumentException("Missing or invalid JobSucceeded fields");
        }
        if (!event.jobId().toString().equals(key)) {
            throw new IllegalArgumentException("Key does not match jobId");
        }
        return new JobSuccess(event.eventId(), event.jobId(), event.tenantId(), event.occurredAt(), event.pageCount());
    }
}
