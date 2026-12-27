package io.kinetiq.job.domain;

import java.util.Optional;

public record ClaimResult(
        Optional<JobClaim> claim,
        int expiredLeases,
        int expiredFailures,
        int attempts,
        Long queueWaitMicros
) {
    public static ClaimResult empty(int expiredLeases, int expiredFailures) {
        return new ClaimResult(Optional.empty(), expiredLeases, expiredFailures, 0, null);
    }
}
