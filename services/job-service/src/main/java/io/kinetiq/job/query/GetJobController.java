package io.kinetiq.job.query;

import java.util.UUID;

import io.kinetiq.job.domain.JobRepository;
import io.kinetiq.job.http.JobResponse;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@Profile("dev")
class GetJobController {
    private final JobRepository jobs;
    private final UUID tenant;

    GetJobController(JobRepository jobs, @Value("${kinetiq.tenant-id}") UUID tenant) {
        this.jobs = jobs;
        this.tenant = tenant;
    }

    @GetMapping("/api/v1/jobs/{id}")
    JobResponse find(@PathVariable UUID id) {
        return jobs.find(tenant, id)
                .map(JobResponse::from)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND));
    }
}
