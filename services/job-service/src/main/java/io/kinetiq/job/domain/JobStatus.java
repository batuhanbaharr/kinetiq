package io.kinetiq.job.domain;

public enum JobStatus {
    QUEUED,
    RUNNING,
    RETRY_WAIT,
    FAILED,
    SUCCEEDED
}
