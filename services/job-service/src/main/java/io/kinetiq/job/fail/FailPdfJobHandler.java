package io.kinetiq.job.fail;

import java.util.Objects;
import java.util.UUID;

import io.kinetiq.job.domain.FailureKind;
import io.kinetiq.job.domain.JobRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Isolation;
import org.springframework.transaction.annotation.Transactional;

@Service
public class FailPdfJobHandler {
    private final JobRepository jobs;

    public FailPdfJobHandler(JobRepository jobs) {
        this.jobs = jobs;
    }

    @Transactional(isolation = Isolation.READ_COMMITTED)
    public boolean handle(UUID tenant, UUID id, long fencingToken, FailureKind kind) {
        if (fencingToken < 1) {
            throw new IllegalArgumentException("Fencing token must be positive");
        }
        return jobs.failPdf(tenant, id, fencingToken, Objects.requireNonNull(kind));
    }
}
