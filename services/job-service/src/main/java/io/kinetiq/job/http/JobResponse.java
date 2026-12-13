package io.kinetiq.job.http;

import java.util.UUID;

import com.fasterxml.jackson.annotation.JsonInclude;
import io.kinetiq.job.domain.Job;

public record JobResponse(UUID id, String fixtureId, String state,
                          @JsonInclude(JsonInclude.Include.NON_NULL) Integer pageCount) {
    public static JobResponse from(Job job) {
        return new JobResponse(job.id(), job.fixtureId(), job.status().name(), job.pageCount());
    }
}
