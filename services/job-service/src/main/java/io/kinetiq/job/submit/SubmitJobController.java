package io.kinetiq.job.submit;

import java.net.URI;
import java.util.UUID;

import io.kinetiq.job.domain.Job;
import io.kinetiq.job.domain.Submission;
import io.kinetiq.job.http.JobResponse;
import io.kinetiq.job.metrics.JobMetrics;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;

@RestController
@Profile("dev")
class SubmitJobController {
    private final SubmitJobHandler handler;
    private final JobMetrics metrics;
    private final UUID tenant;

    SubmitJobController(SubmitJobHandler handler, JobMetrics metrics, @Value("${kinetiq.tenant-id}") UUID tenant) {
        this.handler = handler;
        this.metrics = metrics;
        this.tenant = tenant;
    }

    @PostMapping("/api/v1/jobs")
    ResponseEntity<JobResponse> submit(@RequestHeader("Idempotency-Key") String key,
                                       @RequestBody SubmitJobRequest request) {
        SubmitJobCommand command = new SubmitJobCommand(tenant, key, request.fixtureId());
        Submission submission = handler.submit(command);
        if (submission.created()) {
            metrics.submitted();
        }
        Job job = submission.job();
        URI location = URI.create("/api/v1/jobs/" + job.id());
        return ResponseEntity.accepted().location(location).body(JobResponse.from(job));
    }

    record SubmitJobRequest(String fixtureId) {}
}
