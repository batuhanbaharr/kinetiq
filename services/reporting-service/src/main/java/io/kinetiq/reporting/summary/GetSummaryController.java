package io.kinetiq.reporting.summary;

import java.util.UUID;

import io.kinetiq.reporting.projection.SuccessfulJobs;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Profile("dev")
class GetSummaryController {
    private final SuccessfulJobs jobs;
    private final UUID tenant;

    GetSummaryController(SuccessfulJobs jobs, @Value("${kinetiq.tenant-id}") UUID tenant) {
        this.jobs = jobs;
        this.tenant = tenant;
    }

    @GetMapping("/api/v1/reports/summary")
    SuccessfulJobs.Summary summary() {
        return jobs.summarize(tenant);
    }
}
