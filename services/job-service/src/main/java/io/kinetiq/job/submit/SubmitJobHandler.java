package io.kinetiq.job.submit;

import io.kinetiq.job.domain.Job;
import io.kinetiq.job.domain.JobRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
class SubmitJobHandler {
    private final JobRepository jobs;

    SubmitJobHandler(JobRepository jobs) {
        this.jobs = jobs;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Job handle(SubmitJobCommand command) {
        Job job = jobs.insertOrGet(command.tenant(), command.key(), command.fixtureId());
        if (!job.hasFixture(command.fixtureId())) {
            throw new IdempotencyConflict();
        }
        return job;
    }
}
