package io.kinetiq.reporting;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.UUID;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import io.kinetiq.reporting.projection.JobSuccess;
import io.kinetiq.reporting.projection.SuccessfulJobs;
import org.junit.jupiter.api.*;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@Timeout(60)
class ReportingServiceApplicationTest {
    @Container
    final PostgreSQLContainer db = new PostgreSQLContainer("postgres:16");
    private final UUID tenant = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();
    private final OffsetDateTime time = OffsetDateTime.parse("2020-12-24T11:00:00.123456+01:00");
    private final JobSuccess first = success(tenant, 2);
    private ServletWebServerApplicationContext app;
    private SuccessfulJobs jobs;

    @BeforeEach
    void start() {
        app = (ServletWebServerApplicationContext) new SpringApplicationBuilder(ReportingServiceApplication.class)
                .profiles("dev").run("--server.port=0", "--kinetiq.tenant-id=" + tenant,
                        "--kinetiq.consumer.enabled=false", "--spring.datasource.url=" + db.getJdbcUrl(),
                        "--spring.datasource.username=" + db.getUsername(),
                        "--spring.datasource.password=" + db.getPassword());
        jobs = app.getBean(SuccessfulJobs.class);
    }

    @AfterEach
    void stop() {
        if (app != null) {
            app.close();
        }
    }

    @Test
    void summarizesOnlyTheConfiguredTenantEvenWithCallerOverrides() throws Exception {
        jobs.record(success(other, 50));
        assertSummary(0, 0);
        jobs.record(first);
        assertSummary(1, 2);
        jobs.record(success(tenant, 7));
        assertSummary(2, 9);
        assertEquals(new SuccessfulJobs.Summary(1, 50), jobs.summarize(other));
    }

    @Test
    void missingStorageDoesNotMasqueradeAsAnEmptyReport() throws Exception {
        app.getBean(JdbcTemplate.class).execute("DROP TABLE successful_jobs");
        assertEquals(500, summary().statusCode());
    }

    @Test
    void concurrentReplaysInsertOneFact() throws Exception {
        var barrier = new CyclicBarrier(8);
        try (var pool = Executors.newFixedThreadPool(8)) {
            var attempts = IntStream.range(0, 8).mapToObj(i -> pool.submit(() -> {
                barrier.await(5, TimeUnit.SECONDS);
                return jobs.record(first);
            })).toList();
            long inserted = 0;
            for (var attempt : attempts) {
                if (attempt.get(10, TimeUnit.SECONDS)) {
                    inserted++;
                }
            }
            assertEquals(1, inserted);
        }
        assertSummary(1, 2);
    }

    @Test
    void rollbackDoesNotConsumeTheIdentity() throws Exception {
        app.getBean(TransactionTemplate.class).executeWithoutResult(status -> {
            assertTrue(jobs.record(first));
            assertEquals(new SuccessfulJobs.Summary(1, 2), jobs.summarize(tenant));
            status.setRollbackOnly();
        });
        assertSummary(0, 0);
        assertTrue(jobs.record(first));
        assertSummary(1, 2);
    }

    @Test
    void rejectsConflictingJobOrEventIdentityWithoutChangingEitherTenant() throws Exception {
        jobs.record(first);
        var event = first.eventId();
        var job = first.jobId();
        assertConflict(new JobSuccess(UUID.randomUUID(), job, tenant, time, 2));
        assertConflict(new JobSuccess(event, UUID.randomUUID(), tenant, time, 2));
        assertConflict(new JobSuccess(event, job, other, time, 2));
        assertConflict(new JobSuccess(event, job, tenant, time.plusSeconds(1), 2));
        assertConflict(new JobSuccess(event, job, tenant, time, 3));
        assertSummary(1, 2);
        assertEquals(new SuccessfulJobs.Summary(0, 0), jobs.summarize(other));
    }

    private void assertConflict(JobSuccess conflict) {
        assertThrows(IllegalStateException.class, () -> jobs.record(conflict));
    }

    private JobSuccess success(UUID tenantId, int pages) {
        return new JobSuccess(UUID.randomUUID(), UUID.randomUUID(), tenantId, time, pages);
    }

    private HttpResponse<String> summary() throws Exception {
        var url = "http://127.0.0.1:" + app.getWebServer().getPort() + "/api/v1/reports/summary?tenantId=" + other;
        var request = HttpRequest.newBuilder(URI.create(url)).header("X-Tenant-Id", other.toString())
                .timeout(Duration.ofSeconds(3)).GET().build();
        try (var client = HttpClient.newHttpClient()) {
            return client.send(request, HttpResponse.BodyHandlers.ofString());
        }
    }

    private void assertSummary(long count, long pages) throws Exception {
        var response = summary();
        assertEquals(200, response.statusCode(), response.body());
        var json = new JsonMapper();
        assertEquals(json.readTree("{\"completedJobs\":%d,\"totalPages\":%d}".formatted(count, pages)),
                json.readTree(response.body()));
    }
}
