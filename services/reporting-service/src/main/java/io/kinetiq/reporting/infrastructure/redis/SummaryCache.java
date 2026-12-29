package io.kinetiq.reporting.infrastructure.redis;

import java.time.Duration;
import java.time.temporal.ChronoUnit;
import java.util.UUID;
import java.util.concurrent.ThreadLocalRandom;
import java.util.regex.Pattern;

import io.kinetiq.reporting.projection.SuccessfulJobs.Summary;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.dao.DataAccessException;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Component;

@Component
public class SummaryCache {
    private static final Pattern VALUE = Pattern.compile("([0-9a-f-]{36}):([0-9]{1,19}):([0-9]{1,19})");

    public record Lookup(Summary summary, boolean canPopulate) {}

    private final StringRedisTemplate redis;
    private final MeterRegistry meters;
    private final Timer read;
    private final Timer write;
    private final Duration ttl;
    private final Duration jitter;

    SummaryCache(StringRedisTemplate redis, MeterRegistry meters, @Value("${kinetiq.cache.ttl}") Duration ttl,
                 @Value("${kinetiq.cache.jitter}") Duration jitter) {
        this.redis = redis;
        this.meters = meters;
        if (jitter.isNegative() || ttl.toMillis() <= jitter.toMillis() || ttl.compareTo(Duration.ofDays(1)) > 0) {
            throw new IllegalArgumentException("Expected 0 <= jitter < TTL <= 1 day (millisecond precision)");
        }
        this.ttl = ttl.truncatedTo(ChronoUnit.MILLIS);
        this.jitter = jitter;
        read = timer("get");
        write = timer("set");
    }

    private Timer timer(String operation) {
        return Timer.builder("kinetiq.redis.operation").tag("operation", operation)
                .publishPercentileHistogram().register(meters);
    }

    public Lookup read(UUID tenant) {
        String value;
        try {
            value = read.record(() -> redis.opsForValue().get(key(tenant)));
        } catch (DataAccessException failure) {
            return fallback("get");
        }
        if (value == null) {
            meters.counter("kinetiq.summary.lookups", "result", "miss").increment();
            return new Lookup(null, true);
        }
        var fields = VALUE.matcher(value);
        if (fields.matches() && fields.group(1).equals(tenant.toString())) {
            try {
                long jobs = Long.parseLong(fields.group(2));
                long pages = Long.parseLong(fields.group(3));
                if (jobs == 0 ? pages == 0 : pages >= jobs) {
                    meters.counter("kinetiq.summary.lookups", "result", "hit").increment();
                    return new Lookup(new Summary(jobs, pages), false);
                }
            } catch (NumberFormatException overflow) {
                // Out-of-range fields are incompatible with the SQL aggregate.
            }
        }
        return fallback("decode");
    }

    private Lookup fallback(String operation) {
        meters.counter("kinetiq.redis.errors", "operation", operation).increment();
        meters.counter("kinetiq.summary.lookups", "result", "fallback").increment();
        return new Lookup(null, false);
    }

    public void populate(UUID tenant, Summary summary) {
        String value = tenant + ":" + summary.completedJobs() + ":" + summary.totalPages();
        var lifetime = randomizedTtl();
        try {
            write.record(() -> redis.opsForValue().setIfAbsent(key(tenant), value, lifetime));
        } catch (DataAccessException failure) {
            meters.counter("kinetiq.redis.errors", "operation", "set").increment();
        }
    }

    private Duration randomizedTtl() {
        long reductionMillis = ThreadLocalRandom.current().nextLong(jitter.toMillis() + 1);
        return ttl.minusMillis(reductionMillis);
    }

    private static String key(UUID tenant) {
        return "kinetiq:summary:v1:" + tenant;
    }
}
