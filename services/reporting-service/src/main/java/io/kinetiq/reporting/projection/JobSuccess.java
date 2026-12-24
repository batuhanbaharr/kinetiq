package io.kinetiq.reporting.projection;

import java.time.OffsetDateTime;
import java.util.UUID;

public record JobSuccess(UUID eventId, UUID jobId, UUID tenantId, OffsetDateTime occurredAt, int pageCount) {
    public JobSuccess {
        if (pageCount < 1) {
            throw new IllegalArgumentException("Expected a positive page count");
        }
    }
}
