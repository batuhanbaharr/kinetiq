package io.kinetiq.job.domain;

import java.util.Optional;
import java.util.UUID;

public interface JobRepository {
    /** Requires a READ COMMITTED transaction. Only new keys can raise QueueFull. */
    Submission insertOrGet(UUID tenant, String key, String fixtureId);

    /** Accounts for expired leases and claims a queued job or a due retry. */
    ClaimResult claimNext();

    /** Applies the same eligibility rules to PDF jobs only. */
    ClaimResult claimNextPdf();

    boolean renewPdf(UUID tenant, UUID id, long fencingToken);

    Optional<JobStatus> failPdf(UUID tenant, UUID id, long fencingToken, FailureKind kind);

    /** Atomically records JobSucceeded only for a newly accepted result. */
    Completion completePdf(UUID tenant, UUID id, long fencingToken, int pageCount);

    Optional<Job> find(UUID tenant, UUID id);
}
