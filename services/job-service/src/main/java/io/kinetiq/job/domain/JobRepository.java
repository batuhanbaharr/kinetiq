package io.kinetiq.job.domain;

import java.util.Optional;
import java.util.UUID;

public interface JobRepository {
    /** Returns the inserted job or the existing winner for this tenant and key. */
    Job insertOrGet(UUID tenant, String key, String fixtureId);

    /** Accounts for expired leases and claims a queued job or a due retry. */
    Optional<JobClaim> claimNext();

    /** Applies the same eligibility rules to PDF jobs only. */
    Optional<JobClaim> claimNextPdf();

    boolean renewPdf(UUID tenant, UUID id, long fencingToken);

    boolean failPdf(UUID tenant, UUID id, long fencingToken, FailureKind kind);

    /** Atomically records JobSucceeded only for a newly accepted result. */
    Completion completePdf(UUID tenant, UUID id, long fencingToken, int pageCount);

    Optional<Job> find(UUID tenant, UUID id);
}
