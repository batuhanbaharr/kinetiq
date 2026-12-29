package io.kinetiq.reporting.summary;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;

import io.kinetiq.reporting.infrastructure.redis.SummaryCache;
import io.kinetiq.reporting.projection.SuccessfulJobs;
import io.kinetiq.reporting.projection.SuccessfulJobs.Summary;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;

@Service
class SummaryQuery {
    private final SuccessfulJobs jobs;
    private final SummaryCache cache;
    private final MeterRegistry meters;
    private final boolean enabled;
    private final ConcurrentHashMap<UUID, CompletableFuture<Summary>> inFlight = new ConcurrentHashMap<>();

    SummaryQuery(SuccessfulJobs jobs, SummaryCache cache, MeterRegistry meters,
                 @Value("${kinetiq.cache.enabled}") boolean enabled) {
        this.jobs = jobs;
        this.cache = cache;
        this.meters = meters;
        this.enabled = enabled;
    }

    Summary summarize(UUID tenant) {
        if (!enabled) {
            return jobs.summarize(tenant);
        }
        var result = new CompletableFuture<Summary>();
        var pending = inFlight.putIfAbsent(tenant, result);
        if (pending != null) {
            meters.counter("kinetiq.summary.coalesced").increment();
            return pending.join();
        }
        try {
            Summary summary = load(tenant);
            result.complete(summary);
            return summary;
        } catch (RuntimeException | Error failure) {
            result.completeExceptionally(failure);
            throw failure;
        } finally {
            inFlight.remove(tenant, result);
        }
    }

    private Summary load(UUID tenant) {
        var entry = cache.read(tenant);
        if (entry.summary() != null) {
            return entry.summary();
        }
        Summary fresh = jobs.summarize(tenant);
        if (entry.canPopulate()) {
            cache.populate(tenant, fresh);
        }
        return fresh;
    }
}
