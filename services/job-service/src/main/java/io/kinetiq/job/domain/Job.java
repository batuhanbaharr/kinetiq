package io.kinetiq.job.domain;

import java.util.Objects;
import java.util.UUID;

public final class Job {
    private final UUID id;
    private final String fixtureId;
    private final JobStatus status;
    private final Integer pageCount;

    public Job(UUID id, String fixtureId, JobStatus status, Integer pageCount) {
        this.id = Objects.requireNonNull(id);
        this.fixtureId = Objects.requireNonNull(fixtureId);
        this.status = Objects.requireNonNull(status);
        this.pageCount = pageCount;
    }

    public UUID id() {
        return id;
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

    public boolean hasFixture(String requestedFixtureId) {
        return fixtureId.equals(requestedFixtureId);
    }
}
