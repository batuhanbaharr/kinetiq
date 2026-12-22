package io.kinetiq.job.renew;

import java.util.UUID;

import io.kinetiq.job.domain.JobRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class RenewPdfLeaseHandler {
    private final JobRepository jobs;

    public RenewPdfLeaseHandler(JobRepository jobs) {
        this.jobs = jobs;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean handle(UUID tenant, UUID id, long fencingToken) {
        if (fencingToken < 1) {
            throw new IllegalArgumentException("Fencing token must be positive");
        }
        return jobs.renewPdf(tenant, id, fencingToken);
    }
}
