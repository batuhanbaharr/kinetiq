package io.kinetiq.reporting.infrastructure.kafka;

import java.time.OffsetDateTime;
import java.util.UUID;

import io.kinetiq.reporting.projection.JobSuccess;
import io.kinetiq.reporting.projection.SuccessfulJobs;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.*;

class JobSucceededListenerTest {
    private static final String KEY = "6b410078-5e39-4135-9811-91dc8c977ec6";
    private static final String VALUE = """
            {"eventId":"aba71755-6f5b-4410-8fa5-44c59cb024ac","eventType":"JobSucceeded","schemaVersion":1,
             "jobId":"6b410078-5e39-4135-9811-91dc8c977ec6","tenantId":"61ebd33e-c4c2-47eb-8842-f6b183c72265",
             "occurredAt":"2026-12-24T11:29:25.0477+01:00","pageCount":2}
            """;

    @Test
    void decodesOutboxPayload() {
        assertEquals(new JobSuccess(UUID.fromString("aba71755-6f5b-4410-8fa5-44c59cb024ac"), UUID.fromString(KEY),
                UUID.fromString("61ebd33e-c4c2-47eb-8842-f6b183c72265"),
                OffsetDateTime.parse("2026-12-24T11:29:25.0477+01:00"), 2), JobSucceededListener.decode(KEY, VALUE));
    }

    @ParameterizedTest
    @ValueSource(strings = {"0", "-1", "null", "2147483648"})
    void rejectsInvalidCounts(String count) {
        reject(VALUE.replace("Count\":2", "Count\":" + count));
    }

    @Test
    void rejectsInvalidEnvelopeOrKey() {
        reject(null);
        reject("{");
        reject(VALUE.replace("JobSucceeded", "JobFailed"));
        reject(VALUE.replace("Version\":1", "Version\":2"));
        reject(VALUE.replace("eventId", "unknownField"));
        reject(VALUE.replace("+01:00", ""));
        assertThrows(IllegalArgumentException.class, () -> JobSucceededListener.decode(null, VALUE));
        assertThrows(IllegalArgumentException.class, () -> JobSucceededListener.decode(UUID.randomUUID().toString(), VALUE));
    }

    @Test
    void recordsDelayForNewEventsAndDuplicatesForReplays() {
        var registry = new SimpleMeterRegistry();
        var seen = new boolean[1];
        SuccessfulJobs store = new SuccessfulJobs() {
            @Override
            public boolean record(JobSuccess success) {
                if (!seen[0]) {
                    seen[0] = true;
                    return true;
                }
                return false;
            }

            @Override
            public Summary summarize(UUID tenant) {
                return new Summary(0, 0);
            }
        };
        var listener = new JobSucceededListener(store, registry);
        var record = new ConsumerRecord<>("kinetiq.jobs.v1", 0, 0, KEY, VALUE);

        listener.onRecord(record);
        listener.onRecord(record);

        assertEquals(1, registry.get("kinetiq.projection.delay").timer().count());
        assertEquals(1, registry.get("kinetiq.projection.duplicates").counter().count());
    }

    @Test
    void ignoresNegativeDelayWithoutFailing() {
        var registry = new SimpleMeterRegistry();
        SuccessfulJobs store = new SuccessfulJobs() {
            @Override
            public boolean record(JobSuccess success) {
                return true;
            }

            @Override
            public Summary summarize(UUID tenant) {
                return new Summary(0, 0);
            }
        };
        var futureTime = OffsetDateTime.now().plusHours(1).toString();
        var futurePayload = VALUE.replace("2026-12-24T11:29:25.0477+01:00", futureTime);
        var listener = new JobSucceededListener(store, registry);

        listener.onRecord(new ConsumerRecord<>("kinetiq.jobs.v1", 0, 0, KEY, futurePayload));

        assertEquals(0, registry.get("kinetiq.projection.delay").timer().count());
        assertEquals(0, registry.get("kinetiq.projection.duplicates").counter().count());
    }

    private static void reject(String value) {
        assertThrows(RuntimeException.class, () -> JobSucceededListener.decode(KEY, value));
    }
}
