package io.kinetiq.reporting.projection;

import java.util.UUID;

public interface SuccessfulJobs {
    /** Records a job success and returns true if it was newly inserted, or false on replay. */
    boolean record(JobSuccess success);

    Summary summarize(UUID tenant);

    record Summary(long completedJobs, long totalPages) {}
}
