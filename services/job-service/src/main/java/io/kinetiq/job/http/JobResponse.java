package io.kinetiq.job.http;

import java.time.OffsetDateTime;
import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.kinetiq.job.domain.Job;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record JobResponse(UUID id, String fixtureId, String state,
                          Integer pageCount, OffsetDateTime retryAt) {
    public static JobResponse from(Job job) {
        return new JobResponse(job.id(), job.fixtureId(), job.status().name(), job.pageCount(), job.retryAt());
    }
}
