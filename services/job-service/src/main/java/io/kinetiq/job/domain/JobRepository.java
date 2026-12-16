package io.kinetiq.job.domain;

import java.util.Optional;
import java.util.UUID;

public interface JobRepository {
    /** Returns the inserted job or the existing winner for this tenant and key. */
    Job insertOrGet(UUID tenant, String key, String fixtureId);

    Optional<Job> claimQueued();

    Optional<Job> claimQueuedPdf();

    boolean completePdf(UUID tenant, UUID id, int pageCount);

    Optional<Job> find(UUID tenant, UUID id);
}
