package io.kinetiq.reporting.projection;

import java.util.UUID;

public interface SuccessfulJobs {
    void record(JobSuccess success);

    Summary summarize(UUID tenant);

    record Summary(long completedJobs, long totalPages) {}
}
