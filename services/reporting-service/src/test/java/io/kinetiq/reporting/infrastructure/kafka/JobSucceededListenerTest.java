package io.kinetiq.reporting.infrastructure.kafka;

import java.time.OffsetDateTime;
import java.util.UUID;

import io.kinetiq.reporting.projection.JobSuccess;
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
    @ValueSource(strings = {"0", "-1", "2.0", "\"2\"", "null", "2147483648"})
    void rejectsInvalidCountsWithoutCoercion(String count) {
        reject(VALUE.replace("Count\":2", "Count\":" + count));
    }

    @Test
    void rejectsInvalidEnvelopeOrKey() {
        reject(null);
        reject("{");
        reject(VALUE + "{}");
        reject(VALUE.replace("JobSucceeded", "JobFailed"));
        reject(VALUE.replace("Version\":1", "Version\":2"));
        reject(VALUE.replace("Version\":1", "Version\":\"1\""));
        reject(VALUE.replace("eventId", "missing"));
        reject(VALUE.replace("tenantId", "eventId"));
        reject(VALUE.replace("61ebd33e-c4c2-47eb-8842-f6b183c72265", "1-1-1-1-1"));
        reject(VALUE.replace("+01:00", ""));
        reject(VALUE.replace("0477", "0477001"));
        assertThrows(IllegalArgumentException.class, () -> JobSucceededListener.decode(null, VALUE));
        assertThrows(IllegalArgumentException.class, () -> JobSucceededListener.decode(UUID.randomUUID().toString(), VALUE));
    }

    private static void reject(String value) {
        assertThrows(RuntimeException.class, () -> JobSucceededListener.decode(KEY, value));
    }
}
