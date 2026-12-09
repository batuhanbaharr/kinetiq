package io.kinetiq.job.submit;

public final class InvalidSubmission extends IllegalArgumentException {
    InvalidSubmission(String message) {
        super(message);
    }
}
