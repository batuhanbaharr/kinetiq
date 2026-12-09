package io.kinetiq.job.http;

import java.util.UUID;

import io.kinetiq.job.domain.Job;

public record JobResponse(UUID id, String fixtureId, String state) {
    public static JobResponse from(Job job) {
        return new JobResponse(job.id(), job.fixtureId(), job.status().name());
    }
}
