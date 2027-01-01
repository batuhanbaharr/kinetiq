package io.kinetiq.job;

import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Supplier;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.kinetiq.job.claim.ClaimJobHandler;
import io.kinetiq.job.complete.CompletePdfJobHandler;
import io.kinetiq.job.domain.Completion;
import io.kinetiq.job.domain.FailureKind;
import io.kinetiq.job.domain.Job;
import io.kinetiq.job.domain.JobClaim;
import io.kinetiq.job.domain.JobStatus;
import io.kinetiq.job.fail.FailPdfJobHandler;
import io.kinetiq.job.grpc.PdfWorkerServer;
import io.kinetiq.job.renew.RenewPdfLeaseHandler;
import io.kinetiq.worker.v1.*;
import io.kinetiq.worker.v1.CompletePdfJobResponse.Outcome;
import io.micrometer.core.instrument.MeterRegistry;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.*;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.dao.DataIntegrityViolationException;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.transaction.support.TransactionTemplate;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;

@Testcontainers
@Timeout(60)
class JobServiceApplicationTest {
    private static final String JOBS = "/api/v1/jobs";
    private static final String PDF = "{\"fixtureId\":\"sample-pdf\"}";
    private static final String IMAGE = "{\"fixtureId\":\"sample-image\"}";
    private static final JsonMapper JSON = new JsonMapper();

    private record JobPayload(UUID id, String fixtureId, String state, Integer pageCount) {}

    @Container
    final PostgreSQLContainer db = new PostgreSQLContainer("postgres:16");
    private final UUID tenant = UUID.randomUUID();
    private final HttpClient client = HttpClient.newHttpClient();
    private ManagedChannel channel;
    private ServletWebServerApplicationContext app;

    @BeforeEach
    void start() {
        app = newInstance(tenant);
    }

    private ServletWebServerApplicationContext newInstance(UUID tenantId) {
        return (ServletWebServerApplicationContext) new SpringApplicationBuilder(JobServiceApplication.class)
                .profiles("dev").run("--server.port=0", "--kinetiq.grpc.port=0", "--kinetiq.tenant-id=" + tenantId,
                        "--kinetiq.relay.enabled=false",
                        "--spring.datasource.url=" + db.getJdbcUrl(),
                        "--spring.datasource.username=" + db.getUsername(),
                        "--spring.datasource.password=" + db.getPassword());
    }

    @AfterEach
    void stop() throws InterruptedException {
        if (channel != null) {
            channel.shutdownNow();
        }
        client.close();
        if (app != null) {
            app.close();
        }
        if (channel != null) {
            assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        }
    }

    private PdfWorkerServiceGrpc.PdfWorkerServiceBlockingStub worker() {
        if (channel == null) {
            int port = app.getBean(PdfWorkerServer.class).port();
            channel = ManagedChannelBuilder.forAddress("127.0.0.1", port)
                    .usePlaintext().disableRetry().build();
        }
        return PdfWorkerServiceGrpc.newBlockingStub(channel).withDeadlineAfter(10, TimeUnit.SECONDS);
    }

    private HttpRequest.Builder request(ServletWebServerApplicationContext server, String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + server.getWebServer().getPort() + path))
                .timeout(Duration.ofSeconds(5));
    }

    private HttpResponse<String> post(String key, String json) throws Exception {
        return post(app, key, json);
    }

    private HttpResponse<String> post(ServletWebServerApplicationContext instance, String key, String json) throws Exception {
        var builder = request(instance, JOBS).header("Content-Type", "application/json");
        if (key != null) {
            builder.header("Idempotency-Key", key);
        }
        return client.send(builder.POST(HttpRequest.BodyPublishers.ofString(json)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return client.send(request(app, path).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private JdbcTemplate sql() {
        return app.getBean(JdbcTemplate.class);
    }

    private int count() {
        return sql().queryForObject("SELECT count(*) FROM jobs", Integer.class);
    }

    @Test
    void countsSubmittedClaimedAndCompletedTransitions() throws Exception {
        var registry = app.getBean(MeterRegistry.class);
        var id = JSON.readValue(post("one", PDF).body(), JobPayload.class).id();
        post("one", PDF);
        assertThat(registry.get("kinetiq.jobs.submitted").counter().count()).isOne();

        var claim = worker().claimPdfJob(ClaimPdfJobRequest.getDefaultInstance()).getJob();
        var complete = CompletePdfJobRequest.newBuilder()
                .setTenantId(tenant.toString())
                .setJobId(id.toString())
                .setFencingToken(claim.getFencingToken())
                .setPageCount(2)
                .build();

        sql().execute("ALTER TABLE job_succeeded_outbox ADD CONSTRAINT reject_event CHECK (false)");
        assertThatThrownBy(() -> worker().completePdfJob(complete)).isInstanceOf(StatusRuntimeException.class);
        assertThat(registry.get("kinetiq.jobs.succeeded").counter().count()).isZero();
        sql().execute("ALTER TABLE job_succeeded_outbox DROP CONSTRAINT reject_event");

        assertThat(worker().completePdfJob(complete).getOutcome()).isEqualTo(Outcome.ACCEPTED);
        assertThat(worker().completePdfJob(complete).getOutcome()).isEqualTo(Outcome.ALREADY_ACCEPTED);
        assertThat(worker().completePdfJob(complete.toBuilder().setFencingToken(2).build()).getOutcome())
                .isEqualTo(Outcome.NOT_APPLIED);

        assertThat(registry.get("kinetiq.queue.wait").timer().count()).isOne();
        assertThat(registry.get("kinetiq.jobs.succeeded").counter().count()).isOne();
        assertThat(registry.get("kinetiq.completions.repeated").counter().count()).isOne();
        assertThat(registry.get("kinetiq.completions.rejected").counter().count()).isOne();
    }

    @Test
    @Timeout(20)
    void startedApplicationServesHealth() throws Exception {
        var response = get("/actuator/health");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(JSON.readTree(response.body()).path("status").asString()).isEqualTo("UP");
    }

    @Test
    void restartPreservesJobsAndTenantsCannotReadEachOthersJobs() throws Exception {
        var first = post("retry", PDF);
        assertThat(first.statusCode()).isEqualTo(202);
        var job = JSON.readValue(first.body(), JobPayload.class);
        assertThat(job.fixtureId()).isEqualTo("sample-pdf");
        assertThat(job.state()).isEqualTo("QUEUED");
        String path = first.headers().firstValue("Location").orElseThrow();
        assertThat(path).isEqualTo(JOBS + "/" + job.id());
        assertThat(JSON.readValue(get(path).body(), JobPayload.class)).isEqualTo(job);

        app.close();
        app = newInstance(tenant);
        assertThat(JSON.readValue(get(path).body(), JobPayload.class)).isEqualTo(job);
        var replay = post("retry", "{ \"fixtureId\" : \"sample-pdf\" }");
        assertThat(replay.statusCode()).isEqualTo(202);
        assertThat(JSON.readValue(replay.body(), JobPayload.class)).isEqualTo(job);

        app.close();
        app = newInstance(UUID.randomUUID());
        assertThat(get(path).statusCode()).isEqualTo(404);
        assertThat(post("retry", IMAGE).statusCode()).isEqualTo(202);
        assertThat(count()).isEqualTo(2);
    }

    @Test
    void invalidRequestsLeaveNoRows() throws Exception {
        for (String invalid : List.of("{}", "{", "{\"fixtureId\":\"unknown\"}", "{\"tenantId\":1,\"fixtureId\":\"sample-pdf\"}")) {
            assertThat(post("valid", invalid).statusCode()).isEqualTo(400);
        }
        assertThat(post(null, PDF).statusCode()).isEqualTo(400);
        assertThat(post("invalid key", PDF).statusCode()).isEqualTo(400);
        assertThat(get(JOBS + "/invalid").statusCode()).isEqualTo(400);
        assertThat(count()).isZero();
    }

    @Test
    void twoServersShareTheLastSlot() throws Exception {
        sql().update("UPDATE job_capacity SET max_active = 2 WHERE fixture_id = 'sample-pdf'");
        var existing = post("existing", PDF);
        try (var second = newInstance(tenant); var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var barrier = new CyclicBarrier(12);
            var results = new ArrayList<Future<HttpResponse<String>>>();
            for (int i = 0; i < 12; i++) {
                String key = "race-" + i;
                var server = i % 2 == 0 ? app : second;
                results.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return post(server, key, PDF);
                }));
            }
            int accepted = 0;
            for (var result : results) {
                var response = result.get(10, TimeUnit.SECONDS);
                if (response.statusCode() == 202) {
                    accepted++;
                } else {
                    assertThat(response.statusCode()).isEqualTo(503);
                    assertThat(response.headers().firstValue("Retry-After")).contains("1");
                }
            }
            assertThat(accepted).isOne();
            assertThat(count()).isEqualTo(2);
            assertThat(post(second, "existing", PDF).body()).isEqualTo(existing.body());
            assertThat(post(second, "existing", IMAGE).statusCode()).isEqualTo(409);
            assertThat(post(second, "image", IMAGE).statusCode()).isEqualTo(202);
            assertThat(post(second, "image", PDF).statusCode()).isEqualTo(409);
            assertThat(count()).isEqualTo(3);
        }
    }

    @Test
    void runningAndRetryingJobsHoldCapacityUntilTerminalCommit() throws Exception {
        sql().update("UPDATE job_capacity SET max_active = 1");
        assertThat(post("image", IMAGE).statusCode()).isEqualTo(202);
        assertThat(post("other-image", IMAGE).statusCode()).isEqualTo(503);
        assertThat(post("pdf", PDF).statusCode()).isEqualTo(202);
        var claims = app.getBean(ClaimJobHandler.class);
        var first = claims.handlePdf().orElseThrow();
        UUID id = first.job().id();
        assertThat(post("next", PDF).statusCode()).isEqualTo(503);
        var failures = app.getBean(FailPdfJobHandler.class);
        assertThat(failures.handle(tenant, id, first.fencingToken(), FailureKind.RETRYABLE)).isTrue();
        assertThat(post("next", PDF).statusCode()).isEqualTo(503);
        sql().update("UPDATE jobs SET retry_at = clock_timestamp() WHERE id = ?", id);
        var retry = claims.handlePdf().orElseThrow();
        assertThat(failures.handle(tenant, id, first.fencingToken(), FailureKind.PERMANENT)).isFalse();
        assertThat(post("next", PDF).statusCode()).isEqualTo(503);
        assertThat(failures.handle(tenant, id, retry.fencingToken(), FailureKind.PERMANENT)).isTrue();
        assertThat(post("next", PDF).statusCode()).isEqualTo(202);
        var next = claims.handlePdf().orElseThrow();
        var completion = app.getBean(CompletePdfJobHandler.class);
        assertThat(completion.handle(tenant, next.job().id(), next.fencingToken(), 2)).isEqualTo(Completion.ACCEPTED);
        assertThat(post("another", PDF).statusCode()).isEqualTo(202);
        var meters = app.getBean(MeterRegistry.class);
        assertThat(meters.get("kinetiq.jobs.rejected").counter().count()).isEqualTo(4);
    }

    @Test
    void concurrentSubmissionsHaveOneWinnerPerKey() throws Exception {
        sql().update("UPDATE job_capacity SET max_active = 2");
        race(false);
        race(true);
        assertThat(count()).isEqualTo(2);
    }

    private void race(boolean conflicting) throws Exception {
        String key = conflicting ? "conflict" : "equivalent";
        var barrier = new CyclicBarrier(8);
        var results = new ArrayList<Future<HttpResponse<String>>>();
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            for (int i = 0; i < 8; i++) {
                String body = conflicting && i % 2 == 1 ? IMAGE : PDF;
                results.add(pool.submit(() -> {
                    barrier.await(5, TimeUnit.SECONDS);
                    return post(key, body);
                }));
            }
            var ids = new HashSet<UUID>();
            results.getFirst().get(15, TimeUnit.SECONDS);
            String winner = sql().queryForObject(
                    "SELECT fixture_id FROM jobs WHERE idempotency_key = ?", String.class, key);
            for (int i = 0; i < results.size(); i++) {
                var response = results.get(i).get(15, TimeUnit.SECONDS);
                String fixture = conflicting && i % 2 == 1 ? "sample-image" : "sample-pdf";
                if (fixture.equals(winner)) {
                    assertThat(response.statusCode()).isEqualTo(202);
                    JobPayload job = JSON.readValue(response.body(), JobPayload.class);
                    assertThat(job.fixtureId()).isEqualTo(winner);
                    ids.add(job.id());
                } else {
                    assertThat(response.statusCode()).isEqualTo(409);
                }
            }
            assertThat(ids).hasSize(1);
        }
    }

    @Test
    void rejectedCommitRollsBackJobAndFreesKeyForRetry() throws Exception {
        sql().update("UPDATE job_capacity SET max_active = 1");
        sql().execute("""
                CREATE FUNCTION reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE EXCEPTION 'injected commit failure'; END; $$
                """);
        sql().execute("""
                CREATE CONSTRAINT TRIGGER reject_job AFTER INSERT ON jobs
                DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_commit()
                """);
        assertThat(post("rollback", PDF).statusCode()).isBetween(500, 599);
        assertThat(count()).isZero();
        sql().execute("DROP TRIGGER reject_job ON jobs");
        assertThat(post("rollback", IMAGE).statusCode()).isEqualTo(202);
        assertThat(post("fresh", PDF).statusCode()).isEqualTo(202);
        assertThat(count()).isEqualTo(2);
    }

    @Test
    void competingClaimSkipsTheUncommittedWinner() throws Exception {
        UUID id = JSON.readValue(post("claim", PDF).body(), JobPayload.class).id();
        var claims = app.getBean(ClaimJobHandler.class);
        var transactions = app.getBean(TransactionTemplate.class);

        transactions.executeWithoutResult(status -> {
            Job winner = claims.handle().orElseThrow().job();
            assertThat(winner.tenantId()).isEqualTo(tenant);
            assertThat(winner.id()).isEqualTo(id);
            assertThat(winner.status()).isEqualTo(JobStatus.RUNNING);

            var competitor = CompletableFuture.supplyAsync(claims::handle);
            assertThat(competitor.orTimeout(5, TimeUnit.SECONDS).join()).isEmpty();
        });

        assertThat(JSON.readValue(get(JOBS + "/" + id).body(), JobPayload.class).state()).isEqualTo("RUNNING");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void pdfClaimSkipsAnEarlierImageAndLeavesItAvailable(boolean expiredImage) {
        UUID image = new UUID(0, 1);
        UUID pdf = new UUID(0, 2);
        sql().update("""
                INSERT INTO jobs (id, tenant_id, idempotency_key, fixture_id)
                VALUES (?, ?, 'image', 'sample-image'), (?, ?, 'pdf', 'sample-pdf')
                """, image, tenant, pdf, tenant);
        var claims = app.getBean(ClaimJobHandler.class);
        if (expiredImage) {
            assertThat(claims.handle().orElseThrow().job().id()).isEqualTo(image);
            expireLease(image);
        }

        app.getBean(TransactionTemplate.class).executeWithoutResult(status -> {
            Job winner = claims.handlePdf().orElseThrow().job();
            assertThat(winner.id()).isEqualTo(pdf);
            assertThat(winner.status()).isEqualTo(JobStatus.RUNNING);

            var competitor = CompletableFuture.supplyAsync(claims::handlePdf);
            assertThat(competitor.orTimeout(5, TimeUnit.SECONDS).join()).isEmpty();

            var general = CompletableFuture.supplyAsync(claims::handle);
            var imageClaim = general.orTimeout(5, TimeUnit.SECONDS).join().orElseThrow();
            assertThat(imageClaim.job().id()).isEqualTo(image);
            assertThat(imageClaim.fencingToken()).isEqualTo(expiredImage ? 2 : 1);
        });
    }

    @Test
    void pdfClaimLeavesAnImageOnlyQueueUntouched() throws Exception {
        UUID id = JSON.readValue(post("image", IMAGE).body(), JobPayload.class).id();

        assertThat(app.getBean(ClaimJobHandler.class).handlePdf()).isEmpty();

        assertThat(JSON.readValue(get(JOBS + "/" + id).body(), JobPayload.class).state()).isEqualTo("QUEUED");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rolledBackClaimCanBeClaimedAgain(boolean pdfOnly) throws Exception {
        UUID id = JSON.readValue(post("rollback-claim", PDF).body(), JobPayload.class).id();
        var claims = app.getBean(ClaimJobHandler.class);
        Supplier<Optional<JobClaim>> claim = pdfOnly ? claims::handlePdf : claims::handle;
        var transactions = app.getBean(TransactionTemplate.class);

        transactions.executeWithoutResult(status -> {
            assertThat(claim.get().orElseThrow().job().id()).isEqualTo(id);
            status.setRollbackOnly();
        });

        assertThat(JSON.readValue(get(JOBS + "/" + id).body(), JobPayload.class).state()).isEqualTo("QUEUED");
        Job reclaimed = claim.get().orElseThrow().job();
        assertThat(reclaimed.id()).isEqualTo(id);
        assertThat(reclaimed.status()).isEqualTo(JobStatus.RUNNING);
    }

    @Test
    void rejectedOutboxInsertRollsBackCompletionAndPreservesOwnership() throws Exception {
        post("outbox-rollback", PDF);
        var claim = app.getBean(ClaimJobHandler.class).handlePdf().orElseThrow();
        UUID id = claim.job().id();
        var completions = app.getBean(CompletePdfJobHandler.class);
        sql().execute("ALTER TABLE job_succeeded_outbox ADD CONSTRAINT reject_event CHECK (false)");
        assertThatThrownBy(() -> completions.handle(tenant, id, claim.fencingToken(), 2))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("reject_event");
        assertThat(sql().queryForObject("""
                SELECT state = 'RUNNING' AND page_count IS NULL AND fencing_token = ?
                    AND lease_expires_at > clock_timestamp() FROM jobs WHERE id = ?
                """, Boolean.class, claim.fencingToken(), id)).isTrue();
        assertThat(sql().queryForObject("SELECT count(*) FROM job_succeeded_outbox", Integer.class)).isZero();
        sql().execute("ALTER TABLE job_succeeded_outbox DROP CONSTRAINT reject_event");
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 2)).isEqualTo(Completion.ACCEPTED);
        assertPendingEvent(id, 2);
    }

    private UUID assertPendingEvent(UUID id, int pages) {
        var row = sql().queryForMap("SELECT event_id, job_id, payload::text, published_at FROM job_succeeded_outbox");
        var event = JSON.readTree((String) row.get("payload"));
        assertThat(row.get("published_at")).isNull();
        assertThat(row.get("job_id")).isEqualTo(id);
        assertThat(event.path("eventType").asString()).isEqualTo("JobSucceeded");
        assertThat(event.path("schemaVersion").intValue()).isOne();
        assertThat(event.path("eventId").asString()).isEqualTo(row.get("event_id").toString());
        assertThat(event.path("jobId").asString()).isEqualTo(id.toString());
        assertThat(event.path("tenantId").asString()).isEqualTo(tenant.toString());
        assertThat(event.path("pageCount").intValue()).isEqualTo(pages);
        OffsetDateTime.parse(event.path("occurredAt").asString());
        return (UUID) row.get("event_id");
    }

    @Test
    void acceptedPdfResultSurvivesRetriesAndRestart() throws Exception {
        var submission = post("complete", PDF);
        UUID id = JSON.readValue(submission.body(), JobPayload.class).id();
        String path = submission.headers().firstValue("Location").orElseThrow();
        var completions = app.getBean(CompletePdfJobHandler.class);

        assertThat(completions.handle(tenant, id, 1, 7)).isEqualTo(Completion.NOT_APPLIED);
        assertThat(JSON.readValue(get(path).body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "QUEUED", null));
        var claim = app.getBean(ClaimJobHandler.class).handle().orElseThrow();
        assertThat(claim.job().id()).isEqualTo(id);
        assertThatIllegalArgumentException().isThrownBy(() -> completions.handle(tenant, id, claim.fencingToken(), 0));
        assertThatIllegalArgumentException().isThrownBy(() -> completions.handle(tenant, id, claim.fencingToken(), -1));
        assertThat(completions.handle(UUID.randomUUID(), id, claim.fencingToken(), 7)).isEqualTo(Completion.NOT_APPLIED);
        assertThat(JSON.readValue(get(path).body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "RUNNING", null));
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 7)).isEqualTo(Completion.ACCEPTED);
        UUID eventId = assertPendingEvent(id, 7);
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 7)).isEqualTo(Completion.ALREADY_ACCEPTED);
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 99)).isEqualTo(Completion.NOT_APPLIED);

        app.close();
        app = newInstance(tenant);
        assertThat(assertPendingEvent(id, 7)).isEqualTo(eventId);
        var response = get(path);
        assertThat(response.statusCode()).isEqualTo(200);
        var result = new JobPayload(id, "sample-pdf", "SUCCEEDED", 7);
        assertThat(JSON.readValue(response.body(), JobPayload.class)).isEqualTo(result);
        assertThat(JSON.readValue(post("complete", PDF).body(), JobPayload.class)).isEqualTo(result);
        assertThat(JSON.readTree(response.body()).has("tenantId")).isFalse();

        app.close();
        app = newInstance(UUID.randomUUID());
        assertThat(get(path).statusCode()).isEqualTo(404);
    }

    @Test
    void runningImageAndMissingJobCannotAcceptPdfResults() throws Exception {
        UUID id = JSON.readValue(post("image", IMAGE).body(), JobPayload.class).id();
        var claim = app.getBean(ClaimJobHandler.class).handle().orElseThrow();
        assertThat(claim.job().id()).isEqualTo(id);
        var completions = app.getBean(CompletePdfJobHandler.class);
        assertThat(completions.handle(tenant, UUID.randomUUID(), claim.fencingToken(), 3)).isEqualTo(Completion.NOT_APPLIED);
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 3)).isEqualTo(Completion.NOT_APPLIED);
        var response = get(JOBS + "/" + id);
        assertThat(JSON.readValue(response.body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-image", "RUNNING", null));
        assertThat(JSON.readTree(response.body()).has("pageCount")).isFalse();
    }

    @Test
    void onlyTheCurrentUnexpiredClaimCanComplete() throws Exception {
        post("lease", PDF);
        var claims = app.getBean(ClaimJobHandler.class);
        var completions = app.getBean(CompletePdfJobHandler.class);
        sql().update("UPDATE jobs SET fencing_token = 7");
        var claim = claims.handlePdf().orElseThrow();
        UUID id = claim.job().id();
        assertThat(claim.fencingToken()).isEqualTo(8);
        assertThat(completions.handle(tenant, id, 7, 3)).isEqualTo(Completion.NOT_APPLIED);
        assertThatIllegalArgumentException().isThrownBy(() -> completions.handle(tenant, id, 0, 3));

        assertThat(claims.handle()).isEmpty();
        assertThat(claims.handlePdf()).isEmpty();
        expireLease(id);
        assertThat(completions.handle(tenant, id, 8, 3)).isEqualTo(Completion.NOT_APPLIED);
        assertThat(JSON.readValue(get(JOBS + "/" + id).body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "RUNNING", null));

        var next = claims.handlePdf().orElseThrow();
        assertThat(next.job().id()).isEqualTo(id);
        assertThat(next.job().tenantId()).isEqualTo(tenant);
        assertThat(next.fencingToken()).isEqualTo(9);
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 3)).isEqualTo(Completion.NOT_APPLIED);
        assertThat(completions.handle(UUID.randomUUID(), id, next.fencingToken(), 2)).isEqualTo(Completion.NOT_APPLIED);
        assertThat(sql().queryForObject("SELECT count(*) FROM job_succeeded_outbox", Integer.class)).isZero();
        assertThat(completions.handle(tenant, id, next.fencingToken(), 2)).isEqualTo(Completion.ACCEPTED);
        assertThat(claims.handle()).isEmpty();
        assertThat(JSON.readValue(get(JOBS + "/" + id).body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "SUCCEEDED", 2));
    }

    private void expireLease(UUID id) {
        assertThat(sql().update("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 minute' WHERE id = ?", id))
                .isOne();
    }

    @Test
    void concurrentReclaimSkipsLockedJobAndFencesStaleReport() throws Exception {
        post("reclaim", PDF);
        var claims = app.getBean(ClaimJobHandler.class);
        var original = claims.handlePdf().orElseThrow();
        UUID id = original.job().id();
        expireLease(id);

        app.getBean(TransactionTemplate.class).executeWithoutResult(status -> {
            var winner = claims.handle().orElseThrow();
            assertThat(winner.job().id()).isEqualTo(id);
            assertThat(winner.fencingToken()).isEqualTo(original.fencingToken() + 1);
            assertThat(sql().queryForObject("""
                    SELECT lease_expires_at BETWEEN transaction_timestamp() + interval '1 minute'
                                                AND clock_timestamp() + interval '1 minute'
                    FROM jobs WHERE id = ?
                    """, Boolean.class, id)).isTrue();
            var competitor = CompletableFuture.supplyAsync(claims::handlePdf);
            assertThat(competitor.orTimeout(5, TimeUnit.SECONDS).join()).isEmpty();
        });

        var completions = app.getBean(CompletePdfJobHandler.class);
        assertThat(completions.handle(tenant, id, original.fencingToken(), 8)).isEqualTo(Completion.NOT_APPLIED);
        assertThat(claims.handlePdf()).isEmpty();
    }

    @Test
    void rolledBackReclaimLeavesThePreviousTokenAndExpiredLease() throws Exception {
        post("rollback-reclaim", PDF);
        var claims = app.getBean(ClaimJobHandler.class);
        var original = claims.handle().orElseThrow();
        UUID id = original.job().id();
        expireLease(id);

        app.getBean(TransactionTemplate.class).executeWithoutResult(status -> {
            assertThat(claims.handlePdf().orElseThrow().fencingToken()).isEqualTo(2);
            status.setRollbackOnly();
        });

        assertThat(sql().queryForObject("""
                SELECT state = 'RUNNING' AND fencing_token = 1 AND lease_expires_at <= clock_timestamp()
                FROM jobs WHERE id = ?
                """, Boolean.class, id)).isTrue();
        assertThat(claims.handle().orElseThrow().fencingToken()).isEqualTo(2);
    }

    @Test
    void concurrentIdenticalReportsConfirmTheWinnerOnce() throws Exception {
        post("duplicate", PDF);
        var claim = app.getBean(ClaimJobHandler.class).handlePdf().orElseThrow();
        var completions = app.getBean(CompletePdfJobHandler.class);
        var start = new CyclicBarrier(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return completions.handle(tenant, claim.job().id(), claim.fencingToken(), 2);
            });
            var second = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return completions.handle(tenant, claim.job().id(), claim.fencingToken(), 2);
            });
            assertThat(List.of(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(Completion.ACCEPTED, Completion.ALREADY_ACCEPTED);
        }
        assertPendingEvent(claim.job().id(), 2);
        assertThat(sql().queryForObject("SELECT count(*) FROM job_succeeded_outbox", Integer.class)).isOne();
    }

    @Test
    void competingPdfReportsKeepTheWinningPageCount() throws Exception {
        UUID id = JSON.readValue(post("race", PDF).body(), JobPayload.class).id();
        var claim = app.getBean(ClaimJobHandler.class).handle().orElseThrow();
        assertThat(claim.job().id()).isEqualTo(id);
        var completions = app.getBean(CompletePdfJobHandler.class);
        var start = new CyclicBarrier(2);
        try (var pool = Executors.newVirtualThreadPerTaskExecutor()) {
            var first = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return completions.handle(tenant, id, claim.fencingToken(), 3);
            });
            var second = pool.submit(() -> {
                start.await(5, TimeUnit.SECONDS);
                return completions.handle(tenant, id, claim.fencingToken(), 8);
            });
            var result = first.get(10, TimeUnit.SECONDS);
            assertThat(List.of(result, second.get(10, TimeUnit.SECONDS)))
                    .containsExactlyInAnyOrder(Completion.ACCEPTED, Completion.NOT_APPLIED);
            boolean firstWon = result == Completion.ACCEPTED;
            assertThat(JSON.readValue(get(JOBS + "/" + id).body(), JobPayload.class))
                    .isEqualTo(new JobPayload(id, "sample-pdf", "SUCCEEDED", firstWon ? 3 : 8));
            assertPendingEvent(id, firstWon ? 3 : 8);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void subsequentReportWinsOnlyIfFirstTransactionRollsBack(boolean rollback) throws Exception {
        post("waiting-report", PDF);
        var claim = app.getBean(ClaimJobHandler.class).handle().orElseThrow();
        Job job = claim.job();
        var completions = app.getBean(CompletePdfJobHandler.class);
        var transactions = app.getBean(TransactionTemplate.class);

        transactions.executeWithoutResult(status -> {
            assertThat(completions.handle(job.tenantId(), job.id(), claim.fencingToken(), 3)).isEqualTo(Completion.ACCEPTED);
            if (rollback) {
                status.setRollbackOnly();
            }
        });

        var second = completions.handle(job.tenantId(), job.id(), claim.fencingToken(), 8);
        assertThat(second).isEqualTo(rollback ? Completion.ACCEPTED : Completion.NOT_APPLIED);
        assertThat(JSON.readValue(get(JOBS + "/" + job.id()).body(), JobPayload.class))
                .isEqualTo(new JobPayload(job.id(), "sample-pdf", "SUCCEEDED", rollback ? 8 : 3));
        assertPendingEvent(job.id(), rollback ? 8 : 3);
    }

    @Test
    void renewsOnlyTheLiveTenantAndToken() throws Exception {
        post("heartbeat", PDF);
        var claims = app.getBean(ClaimJobHandler.class);
        var claim = claims.handlePdf().orElseThrow();
        UUID id = claim.job().id();
        var request = RenewPdfLeaseRequest.newBuilder().setJobId(id.toString())
                .setTenantId(tenant.toString()).setFencingToken(claim.fencingToken()).build();
        var other = request.toBuilder().setTenantId(UUID.randomUUID().toString()).build();
        assertThat(worker().renewPdfLease(other).getRenewed()).isFalse();
        sql().update("UPDATE jobs SET lease_expires_at = clock_timestamp() + interval '10 seconds'");
        assertThat(worker().renewPdfLease(request).getRenewed()).isTrue();
        assertThat(sql().queryForObject("""
                SELECT lease_expires_at > clock_timestamp() + interval '50 seconds' AND fencing_token = 1
                FROM jobs
                """, Boolean.class)).isTrue();
        expireLease(id);
        assertThat(worker().renewPdfLease(request).getRenewed()).isFalse();
        var next = claims.handlePdf().orElseThrow();
        assertThat(worker().renewPdfLease(request).getRenewed()).isFalse();
        assertThat(app.getBean(CompletePdfJobHandler.class).handle(tenant, id, next.fencingToken(), 2))
                .isEqualTo(Completion.ACCEPTED);
        var finished = request.toBuilder().setFencingToken(next.fencingToken()).build();
        assertThat(worker().renewPdfLease(finished).getRenewed()).isFalse();
    }

    @Test
    void renewedLeaseWinsAgainstReclamationEvenAfterOriginalExpiry() throws Exception {
        post("renew-race", PDF);
        var claims = app.getBean(ClaimJobHandler.class);
        var claim = claims.handlePdf().orElseThrow();
        var renewals = app.getBean(RenewPdfLeaseHandler.class);
        sql().update("UPDATE jobs SET lease_expires_at = clock_timestamp() + interval '2 seconds'");
        app.getBean(TransactionTemplate.class).executeWithoutResult(status -> {
            assertThat(renewals.handle(tenant, claim.job().id(), claim.fencingToken())).isTrue();
            var competing = CompletableFuture.supplyAsync(() -> {
                await().atMost(Duration.ofSeconds(5)).until(() -> sql().queryForObject(
                        "SELECT lease_expires_at <= clock_timestamp() FROM jobs", Boolean.class));
                return claims.handlePdf();
            });
            assertThat(competing.orTimeout(7, TimeUnit.SECONDS).join()).isEmpty();
        });
        assertThat(claims.handlePdf()).isEmpty();
    }

    @ParameterizedTest
    @ValueSource(strings = {"complete", "renew", "fail"})
    void expiredLeaseRejectsCompletionRenewalAndFailure(String operation) throws Exception {
        post("expired-op", PDF);
        var claim = app.getBean(ClaimJobHandler.class).handlePdf().orElseThrow();
        sql().update("UPDATE jobs SET lease_expires_at = clock_timestamp() - interval '1 second' WHERE id = ?",
                claim.job().id());
        boolean applied = switch (operation) {
            case "renew" -> app.getBean(RenewPdfLeaseHandler.class)
                    .handle(tenant, claim.job().id(), claim.fencingToken());
            case "fail" -> app.getBean(FailPdfJobHandler.class)
                    .handle(tenant, claim.job().id(), claim.fencingToken(), FailureKind.PERMANENT);
            default -> app.getBean(CompletePdfJobHandler.class)
                    .handle(tenant, claim.job().id(), claim.fencingToken(), 8) == Completion.ACCEPTED;
        };
        assertThat(applied).isFalse();
    }

    @Test
    void concurrentPdfClaimsAssignEachJobOnce() throws Exception {
        UUID id = JSON.readValue(post("single-claim", PDF).body(), JobPayload.class).id();
        var claims = app.getBean(ClaimJobHandler.class);
        var ready = new CountDownLatch(2);
        var start = new CountDownLatch(1);
        try (var pool = Executors.newFixedThreadPool(2)) {
            Callable<Optional<JobClaim>> claimTask = () -> {
                ready.countDown();
                assertThat(start.await(5, TimeUnit.SECONDS)).isTrue();
                return claims.handlePdf();
            };
            var first = pool.submit(claimTask);
            var second = pool.submit(claimTask);
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            var claimed = List.of(first.get(5, TimeUnit.SECONDS), second.get(5, TimeUnit.SECONDS)).stream()
                    .flatMap(Optional::stream)
                    .toList();
            assertThat(claimed).hasSize(1);
            assertThat(claimed.getFirst().job().id()).isEqualTo(id);
        }
    }

    @Test
    void migrationPreservesExistingJobsAndEnforcesResultConsistency() {
        var migrations = Flyway.configure().dataSource(db.getJdbcUrl(), db.getUsername(), db.getPassword())
                .schemas("upgrade");
        migrations.target("2").load().migrate();
        UUID legacy = new UUID(0, 1);
        UUID queued = new UUID(0, 2);
        sql().update("""
                INSERT INTO upgrade.jobs (id, tenant_id, idempotency_key, fixture_id, state)
                VALUES (?, ?, 'queued', 'sample-pdf', 'QUEUED'), (?, ?, 'running', 'sample-pdf', 'RUNNING')
                """, queued, tenant, legacy, tenant);
        migrations.target("3").load().migrate();

        assertThat(sql().queryForList("SELECT state FROM upgrade.jobs WHERE page_count IS NULL", String.class))
                .containsExactlyInAnyOrder("QUEUED", "RUNNING");
        for (String change : List.of("page_count = 1", "state = 'SUCCEEDED'",
                "state = 'SUCCEEDED', page_count = 0",
                "state = 'SUCCEEDED', page_count = 1, fixture_id = 'sample-image'")) {
            assertThatThrownBy(() -> sql().update("UPDATE upgrade.jobs SET " + change + " WHERE state = 'RUNNING'"))
                    .isInstanceOf(DataIntegrityViolationException.class)
                    .hasMessageContaining("jobs_pdf_result_check");
        }

        sql().update("""
                INSERT INTO upgrade.jobs (id, tenant_id, idempotency_key, fixture_id, state, page_count)
                VALUES (?, ?, 'done', 'sample-pdf', 'SUCCEEDED', 2)
                """, UUID.randomUUID(), tenant);
        migrations.target("4").load().migrate();
        assertThat(sql().queryForList("""
                SELECT state FROM upgrade.jobs WHERE fencing_token = 0 AND (
                    (state = 'RUNNING' AND lease_expires_at <= clock_timestamp())
                    OR (state = 'QUEUED' AND lease_expires_at IS NULL)
                    OR (state = 'SUCCEEDED' AND page_count = 2 AND lease_expires_at IS NULL))
                """, String.class)).containsExactlyInAnyOrder("QUEUED", "RUNNING", "SUCCEEDED");
        assertThatThrownBy(() -> sql().update("UPDATE upgrade.jobs SET state = 'RUNNING' WHERE state = 'QUEUED'"))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("jobs_lease_check");

        sql().update("""
                INSERT INTO upgrade.jobs (id, tenant_id, idempotency_key, fixture_id, state, fencing_token, lease_expires_at)
                VALUES (?, ?, 'over-limit', 'sample-pdf', 'RUNNING', 9, clock_timestamp())
                """, UUID.randomUUID(), tenant);
        migrations.target("5").load().migrate();
        migrations.target("6").load().migrate();
        migrations.target("7").load().migrate();
        migrations.target("8").load().migrate();
        assertThat(sql().queryForObject("SELECT count(submitted_at) FROM upgrade.jobs", Integer.class)).isZero();
        assertThat(sql().queryForObject("SELECT count(*) FROM upgrade.job_succeeded_outbox", Integer.class)).isZero();
        assertThatThrownBy(() -> sql().update("UPDATE upgrade.jobs SET state = 'RETRY_WAIT' WHERE state = 'QUEUED'"))
                .isInstanceOf(DataIntegrityViolationException.class).hasMessageContaining("jobs_retry_check");

        app.getBean(TransactionTemplate.class).executeWithoutResult(status -> {
            sql().execute("SET LOCAL search_path TO upgrade");
            var claims = app.getBean(ClaimJobHandler.class);
            var recovered = claims.handlePdf().orElseThrow();
            assertThat(recovered.job().id()).isEqualTo(legacy);
            assertThat(recovered.fencingToken()).isOne();
            assertThat(sql().queryForObject("""
                    SELECT state = 'FAILED' AND attempts = 3 AND fencing_token = 9
                    FROM jobs WHERE idempotency_key = 'over-limit'
                    """, Boolean.class)).isTrue();
            assertThat(claims.handle().orElseThrow().job().id()).isEqualTo(queued);
            assertThat(claims.handle()).isEmpty();
            assertThat(sql().queryForObject("SELECT page_count FROM jobs WHERE state = 'SUCCEEDED'", Integer.class))
                    .isEqualTo(2);
        });
    }

    @Test
    void workerClaimsOnlyPdfAndRestShowsFirstAcceptedResult() throws Exception {
        var request = ClaimPdfJobRequest.getDefaultInstance();
        assertThat(worker().claimPdfJob(request).hasJob()).isFalse();
        var image = post("image", IMAGE);
        assertThat(worker().claimPdfJob(request).hasJob()).isFalse();
        var submission = post("pdf", PDF);
        UUID id = JSON.readValue(submission.body(), JobPayload.class).id();
        String path = submission.headers().firstValue("Location").orElseThrow();

        var claim = worker().claimPdfJob(request);
        assertThat(claim.hasJob()).isTrue();
        assertThat(claim.getJob()).isEqualTo(ClaimedPdfJob.newBuilder()
                .setTenantId(tenant.toString()).setJobId(id.toString()).setFixtureId("sample-pdf")
                .setFencingToken(1).build());
        assertThat(worker().claimPdfJob(request).hasJob()).isFalse();
        var imagePath = image.headers().firstValue("Location").orElseThrow();
        assertThat(JSON.readValue(get(imagePath).body(), JobPayload.class).state()).isEqualTo("QUEUED");

        var report = CompletePdfJobRequest.newBuilder()
                .setTenantId(tenant.toString()).setJobId(id.toString()).setPageCount(7)
                .setFencingToken(claim.getJob().getFencingToken()).build();
        var stale = report.toBuilder().setFencingToken(2).build();
        assertThat(worker().completePdfJob(stale).getOutcome()).isEqualTo(Outcome.NOT_APPLIED);
        var mismatch = report.toBuilder().setTenantId(UUID.randomUUID().toString()).build();
        assertThat(worker().completePdfJob(mismatch).getOutcome()).isEqualTo(Outcome.NOT_APPLIED);
        assertThat(worker().completePdfJob(report).getOutcome()).isEqualTo(Outcome.ACCEPTED);
        assertThat(worker().completePdfJob(report).getOutcome()).isEqualTo(Outcome.ALREADY_ACCEPTED);
        assertThat(worker().completePdfJob(mismatch).getOutcome()).isEqualTo(Outcome.NOT_APPLIED);
        assertThat(worker().completePdfJob(stale).getOutcome()).isEqualTo(Outcome.NOT_APPLIED);
        assertThat(sql().queryForObject("SELECT count(*) FROM job_succeeded_outbox", Integer.class)).isOne();
        var conflict = report.toBuilder().setPageCount(99).build();
        assertThat(worker().completePdfJob(conflict).getOutcome()).isEqualTo(Outcome.NOT_APPLIED);
        var result = get(path);
        assertThat(result.statusCode()).isEqualTo(200);
        assertThat(JSON.readValue(result.body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "SUCCEEDED", 7));
    }

    @Test
    void failureIsFencedAndRetrySurvivesRestart() throws Exception {
        post("retryable", PDF);
        var claim = worker().claimPdfJob(ClaimPdfJobRequest.getDefaultInstance()).getJob();
        var report = FailPdfJobRequest.newBuilder().setJobId(claim.getJobId()).setTenantId(claim.getTenantId())
                .setFencingToken(claim.getFencingToken()).setKind(FailPdfJobRequest.Kind.RETRYABLE).build();
        var mismatch = report.toBuilder().setTenantId(UUID.randomUUID().toString()).build();
        assertThat(worker().failPdfJob(mismatch).getAccepted()).isFalse();
        assertThat(worker().failPdfJob(report).getAccepted()).isTrue();
        assertThat(worker().failPdfJob(report).getAccepted()).isFalse();
        var path = JOBS + "/" + claim.getJobId();
        var retryState = JSON.readTree(get(path).body());
        assertThat(retryState.path("state").asString()).isEqualTo("RETRY_WAIT");
        assertThat(retryState.has("retryAt")).isTrue();

        channel.shutdownNow();
        assertThat(channel.awaitTermination(5, TimeUnit.SECONDS)).isTrue();
        channel = null;
        app.close();
        app = newInstance(tenant);
        assertThat(JSON.readTree(post("retryable", PDF).body())).isEqualTo(retryState);
        var claims = app.getBean(ClaimJobHandler.class);
        var retry = await().atMost(Duration.ofSeconds(6)).until(claims::handlePdf, Optional::isPresent).orElseThrow();
        assertThat(retry.fencingToken()).isEqualTo(2);
        assertThat(worker().failPdfJob(report).getAccepted()).isFalse();
        assertThat(sql().queryForObject("SELECT attempts FROM jobs", Integer.class)).isEqualTo(2);
        var permanent = report.toBuilder().setFencingToken(2).setKind(FailPdfJobRequest.Kind.PERMANENT).build();
        assertThat(worker().failPdfJob(permanent).getAccepted()).isTrue();
        assertThat(claims.handle()).isEmpty();
        var failed = JSON.readTree(get(path).body());
        assertThat(failed.path("state").asString()).isEqualTo("FAILED");
        assertThat(failed.has("retryAt")).isFalse();
        assertThat(failed.has("pageCount")).isFalse();
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void abandonmentAndReportedFailuresShareTheLimit(boolean abandonLast) throws Exception {
        post("budget", PDF);
        var claimRequest = ClaimPdfJobRequest.getDefaultInstance();
        var first = worker().claimPdfJob(claimRequest).getJob();
        UUID id = UUID.fromString(first.getJobId());
        var deadline = sql().queryForObject("""
                UPDATE jobs SET lease_expires_at = clock_timestamp() RETURNING lease_expires_at
                """, java.sql.Timestamp.class);
        assertThat(worker().failPdfJob(FailPdfJobRequest.newBuilder()
                .setTenantId(tenant.toString()).setJobId(id.toString())
                .setFencingToken(first.getFencingToken()).setKind(FailPdfJobRequest.Kind.PERMANENT).build())
                .getAccepted()).isFalse();
        assertThat(worker().claimPdfJob(claimRequest).hasJob()).isFalse();
        assertThat(sql().queryForObject("""
                SELECT state = 'RETRY_WAIT' AND retry_at = ?::timestamptz + interval '2 seconds'
                    AND attempts = 1 FROM jobs
                """, Boolean.class, deadline)).isTrue();
        sql().update("UPDATE jobs SET retry_at = clock_timestamp()");
        var second = worker().claimPdfJob(claimRequest).getJob();
        assertThat(second.getFencingToken()).isEqualTo(2);
        assertThat(worker().failPdfJob(FailPdfJobRequest.newBuilder()
                .setTenantId(tenant.toString()).setJobId(id.toString())
                .setFencingToken(second.getFencingToken()).setKind(FailPdfJobRequest.Kind.RETRYABLE).build())
                .getAccepted()).isTrue();
        sql().update("UPDATE jobs SET retry_at = clock_timestamp()");
        var last = worker().claimPdfJob(claimRequest).getJob();
        assertThat(last.getFencingToken()).isEqualTo(3);
        if (abandonLast) {
            expireLease(id);
        } else {
            assertThat(worker().failPdfJob(FailPdfJobRequest.newBuilder()
                    .setTenantId(tenant.toString()).setJobId(id.toString())
                    .setFencingToken(last.getFencingToken()).setKind(FailPdfJobRequest.Kind.RETRYABLE).build())
                    .getAccepted()).isTrue();
        }
        assertThat(worker().claimPdfJob(claimRequest).hasJob()).isFalse();
        assertThat(app.getBean(ClaimJobHandler.class).handle()).isEmpty();
        assertThat(sql().queryForObject("""
                SELECT attempts = 3 AND fencing_token = 3 AND state = 'FAILED'
                    AND lease_expires_at IS NULL AND retry_at IS NULL FROM jobs
                """, Boolean.class)).isTrue();
        var meters = app.getBean(MeterRegistry.class);
        assertThat(meters.get("kinetiq.jobs.failed").counter().count()).isOne();
        assertThat(meters.get("kinetiq.jobs.retried").counter().count()).isEqualTo(2);
        assertThat(meters.get("kinetiq.leases.expired").counter().count()).isEqualTo(abandonLast ? 2 : 1);
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void committedOutcomeRejectsSubsequentRenewal(boolean succeed) throws Exception {
        post("fail-race", PDF);
        var claim = app.getBean(ClaimJobHandler.class).handlePdf().orElseThrow();
        var failures = app.getBean(FailPdfJobHandler.class);
        var renewal = app.getBean(RenewPdfLeaseHandler.class);
        UUID id = claim.job().id();
        if (succeed) {
            var completions = app.getBean(CompletePdfJobHandler.class);
            assertThat(completions.handle(tenant, id, claim.fencingToken(), 2)).isEqualTo(Completion.ACCEPTED);
        } else {
            assertThat(failures.handle(tenant, id, claim.fencingToken(), FailureKind.PERMANENT)).isTrue();
        }
        assertThat(renewal.handle(tenant, id, claim.fencingToken())).isFalse();
        assertThat(app.getBean(CompletePdfJobHandler.class).handle(tenant, id, claim.fencingToken(), 2))
                .isEqualTo(succeed ? Completion.ALREADY_ACCEPTED : Completion.NOT_APPLIED);
        assertThat(failures.handle(tenant, id, claim.fencingToken(), FailureKind.RETRYABLE)).isFalse();
    }

    @Test
    void workerValidatesBeforeOpeningTransactionsAndHidesDatabaseFailures() {
        var valid = CompletePdfJobRequest.newBuilder().setTenantId(tenant.toString())
                .setJobId(UUID.randomUUID().toString()).setPageCount(1).setFencingToken(1).build();
        db.stop();
        for (var invalid : List.of(
                valid.toBuilder().clearFencingToken().build(),
                valid.toBuilder().setFencingToken(-1).build(),
                valid.toBuilder().clearTenantId().build(),
                valid.toBuilder().setTenantId("1-2-3-4-5").build(),
                valid.toBuilder().clearJobId().build(),
                valid.toBuilder().setJobId("invalid").build(),
                valid.toBuilder().setPageCount(0).build(),
                valid.toBuilder().setPageCount(-1).build())) {
            var failure = Assertions.assertThrows(StatusRuntimeException.class, () -> worker().completePdfJob(invalid));
            assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        }

        var renew = RenewPdfLeaseRequest.newBuilder().setJobId(valid.getJobId())
                .setTenantId(valid.getTenantId()).setFencingToken(1).build();
        var fail = FailPdfJobRequest.newBuilder().setJobId(valid.getJobId())
                .setTenantId(valid.getTenantId()).setFencingToken(1).build();
        assertThat(Assertions.assertThrows(StatusRuntimeException.class, () -> worker().failPdfJob(fail))
                .getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertThat(Assertions.assertThrows(StatusRuntimeException.class,
                () -> worker().renewPdfLease(renew.toBuilder().clearFencingToken().build()))
                .getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
        assertUnavailable(() -> worker().renewPdfLease(renew));
        assertUnavailable(() -> worker().failPdfJob(fail.toBuilder().setKind(FailPdfJobRequest.Kind.RETRYABLE).build()));
        assertUnavailable(() -> worker().claimPdfJob(ClaimPdfJobRequest.getDefaultInstance()));
        assertUnavailable(() -> worker().completePdfJob(valid));
    }

    private void assertUnavailable(Runnable call) {
        var failure = Assertions.assertThrows(StatusRuntimeException.class, call::run);
        assertThat(failure.getStatus().getCode()).isEqualTo(Status.Code.UNAVAILABLE);
        assertThat(failure.getStatus().getDescription()).isEqualTo("Job storage unavailable");
    }

    @Test
    void unavailableDatabaseCannotAcceptJobs() throws Exception {
        db.stop();
        assertThat(post("offline", PDF).statusCode()).isEqualTo(503);
    }
}
