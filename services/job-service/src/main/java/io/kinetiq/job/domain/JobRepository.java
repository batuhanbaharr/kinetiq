package io.kinetiq.job.domain;

import java.util.Optional;
import java.util.UUID;

public interface JobRepository {
    /** Returns the inserted job or the existing winner for this tenant and key. */
    Job insertOrGet(UUID tenant, String key, String fixtureId);

    /** Claims a queued job or a running job whose lease has expired. */
    Optional<JobClaim> claimNext();

    /** Applies the same eligibility rules to PDF jobs only. */
    Optional<JobClaim> claimNextPdf();

    boolean completePdf(UUID tenant, UUID id, long fencingToken, int pageCount);

    Optional<Job> find(UUID tenant, UUID id);
}
