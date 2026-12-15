package io.kinetiq.job.complete;

import java.util.UUID;

import io.kinetiq.job.domain.JobRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class CompletePdfJobHandler {
    private final JobRepository jobs;

    public CompletePdfJobHandler(JobRepository jobs) {
        this.jobs = jobs;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean handle(UUID tenant, UUID id, int pageCount) {
        if (pageCount < 1) {
            throw new IllegalArgumentException("Page count must be positive");
        }
        return jobs.completePdf(tenant, id, pageCount);
    }
}
