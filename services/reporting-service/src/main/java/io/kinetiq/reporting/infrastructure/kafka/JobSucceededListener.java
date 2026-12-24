package io.kinetiq.reporting.infrastructure.kafka;

import java.time.OffsetDateTime;
import java.util.UUID;

import io.kinetiq.reporting.projection.JobSuccess;
import io.kinetiq.reporting.projection.SuccessfulJobs;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.stereotype.Component;
import tools.jackson.databind.DeserializationFeature;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

@Component
class JobSucceededListener {
    private static final JsonMapper JSON = JsonMapper.builder()
            .enable(DeserializationFeature.FAIL_ON_READING_DUP_TREE_KEY)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .build();

    private final SuccessfulJobs jobs;

    JobSucceededListener(SuccessfulJobs jobs) {
        this.jobs = jobs;
    }

    void onRecord(ConsumerRecord<String, String> record) {
        jobs.record(decode(record.key(), record.value()));
    }

    static JobSuccess decode(String key, String value) {
        if (value == null) {
            throw new IllegalArgumentException("Unexpected tombstone");
        }
        var event = JSON.readTree(value);
        var version = event.path("schemaVersion");
        var pages = event.path("pageCount");
        if (!event.isObject() || event.size() != 7 || !"JobSucceeded".equals(event.path("eventType").stringValue())
                || !version.isInt() || version.intValue() != 1 || !pages.isInt()) {
            throw new IllegalArgumentException("Expected JobSucceeded v1");
        }
        var jobId = uuid(event, "jobId");
        if (!jobId.toString().equals(key)) {
            throw new IllegalArgumentException("Key does not match jobId");
        }
        var occurredAt = OffsetDateTime.parse(event.path("occurredAt").stringValue(""));
        // PostgreSQL timestamps have microsecond precision. Never round two distinct facts into a match.
        if (occurredAt.getNano() % 1000 != 0) {
            throw new IllegalArgumentException("Expected a PostgreSQL timestamp");
        }
        return new JobSuccess(uuid(event, "eventId"), jobId, uuid(event, "tenantId"), occurredAt, pages.intValue());
    }

    private static UUID uuid(JsonNode event, String field) {
        var text = event.path(field).stringValue("");
        var id = UUID.fromString(text);
        if (!id.toString().equals(text)) {
            throw new IllegalArgumentException("Expected canonical UUID for " + field);
        }
        return id;
    }
}
