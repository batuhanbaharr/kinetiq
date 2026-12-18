package io.kinetiq.job.claim;

import java.util.Optional;

import io.kinetiq.job.domain.JobClaim;
import io.kinetiq.job.domain.JobRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class ClaimJobHandler {
    private final JobRepository jobs;

    public ClaimJobHandler(JobRepository jobs) {
        this.jobs = jobs;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Optional<JobClaim> handle() {
        return jobs.claimQueued();
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public Optional<JobClaim> handlePdf() {
        return jobs.claimQueuedPdf();
    }
}
