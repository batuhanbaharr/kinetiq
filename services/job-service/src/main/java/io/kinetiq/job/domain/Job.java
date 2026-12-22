package io.kinetiq.job.domain;

import java.time.OffsetDateTime;
import java.util.Objects;
import java.util.UUID;

public final class Job {
    private final UUID id;
    private final UUID tenantId;
    private final String fixtureId;
    private final JobStatus status;
    private final Integer pageCount;
    private final OffsetDateTime retryAt;

    public Job(UUID id, UUID tenantId, String fixtureId, JobStatus status, Integer pageCount,
               OffsetDateTime retryAt) {
        this.id = Objects.requireNonNull(id);
        this.tenantId = Objects.requireNonNull(tenantId);
        this.fixtureId = Objects.requireNonNull(fixtureId);
        this.status = Objects.requireNonNull(status);
        this.pageCount = pageCount;
        this.retryAt = retryAt;
    }

    public UUID id() {
        return id;
    }

    public UUID tenantId() {
        return tenantId;
    }

    public String fixtureId() {
        return fixtureId;
    }

    public JobStatus status() {
        return status;
    }

    public Integer pageCount() {
        return pageCount;
    }

    public OffsetDateTime retryAt() {
        return retryAt;
    }

    public boolean hasFixture(String requestedFixtureId) {
        return fixtureId.equals(requestedFixtureId);
    }
}
