package io.kinetiq.job.domain;

public record JobClaim(Job job, long fencingToken) {}
