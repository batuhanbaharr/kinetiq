package io.kinetiq.job;

import java.util.Set;
import java.util.regex.Pattern;

record Submission(String fixtureId) {
    private static final Set<String> FIXTURES = Set.of("sample-pdf", "sample-image");
    private static final Pattern KEY = Pattern.compile("[A-Za-z0-9._-]{1,128}");

    Submission {
        if (fixtureId == null || !FIXTURES.contains(fixtureId)) {
            throw new IllegalArgumentException("Unknown fixtureId");
        }
    }

    static boolean validKey(String key) {
        return key != null && KEY.matcher(key).matches();
    }
}
