package io.kinetiq.job.submit;

import java.util.Objects;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

record SubmitJobCommand(UUID tenant, String key, String fixtureId) {
    private static final Set<String> FIXTURES = Set.of("sample-pdf", "sample-image");
    private static final Pattern KEY = Pattern.compile("[A-Za-z0-9._-]{1,128}");

    SubmitJobCommand {
        Objects.requireNonNull(tenant);
        if (fixtureId == null || !FIXTURES.contains(fixtureId)) {
            throw new InvalidSubmission("Unknown fixtureId");
        }
        if (key == null || !KEY.matcher(key).matches()) {
            throw new InvalidSubmission("Invalid Idempotency-Key");
        }
    }
}
