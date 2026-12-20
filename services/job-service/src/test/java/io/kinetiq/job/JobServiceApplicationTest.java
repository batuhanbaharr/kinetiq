package io.kinetiq.job;

import java.net.URI;
import java.net.http.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.function.Supplier;

import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import io.kinetiq.job.claim.ClaimJobHandler;
import io.kinetiq.job.complete.CompletePdfJobHandler;
import io.kinetiq.job.domain.Job;
import io.kinetiq.job.domain.JobClaim;
import io.kinetiq.job.domain.JobStatus;
import io.kinetiq.job.grpc.PdfWorkerServer;
import io.kinetiq.worker.v1.*;
import io.kinetiq.worker.v1.CompletePdfJobResponse.Outcome;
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
        start(tenant);
    }

    private void start(UUID tenantId) {
        app = (ServletWebServerApplicationContext) new SpringApplicationBuilder(JobServiceApplication.class)
                .profiles("dev").run("--server.port=0", "--kinetiq.grpc.port=0", "--kinetiq.tenant-id=" + tenantId,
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

    private HttpRequest.Builder request(String path) {
        return HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + app.getWebServer().getPort() + path))
                .timeout(Duration.ofSeconds(5));
    }

    private HttpResponse<String> post(String key, String json) throws Exception {
        var builder = request(JOBS).header("Content-Type", "application/json");
        if (key != null) {
            builder.header("Idempotency-Key", key);
        }
        return client.send(builder.POST(HttpRequest.BodyPublishers.ofString(json)).build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return client.send(request(path).GET().build(), HttpResponse.BodyHandlers.ofString());
    }

    private JdbcTemplate sql() {
        return app.getBean(JdbcTemplate.class);
    }

    private int count() {
        return sql().queryForObject("SELECT count(*) FROM jobs", Integer.class);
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
        start(tenant);
        assertThat(JSON.readValue(get(path).body(), JobPayload.class)).isEqualTo(job);
        var replay = post("retry", "{ \"fixtureId\" : \"sample-pdf\" }");
        assertThat(replay.statusCode()).isEqualTo(202);
        assertThat(JSON.readValue(replay.body(), JobPayload.class)).isEqualTo(job);

        app.close();
        start(UUID.randomUUID());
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
    void concurrentSubmissionsHaveOneWinnerPerKey() throws Exception {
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
        assertThat(count()).isOne();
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
    void acceptedPdfResultSurvivesRetriesAndRestart() throws Exception {
        var submission = post("complete", PDF);
        UUID id = JSON.readValue(submission.body(), JobPayload.class).id();
        String path = submission.headers().firstValue("Location").orElseThrow();
        var completions = app.getBean(CompletePdfJobHandler.class);

        assertThat(completions.handle(tenant, id, 1, 7)).isFalse();
        assertThat(JSON.readValue(get(path).body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "QUEUED", null));
        var claim = app.getBean(ClaimJobHandler.class).handle().orElseThrow();
        assertThat(claim.job().id()).isEqualTo(id);
        assertThatIllegalArgumentException().isThrownBy(() -> completions.handle(tenant, id, claim.fencingToken(), 0));
        assertThatIllegalArgumentException().isThrownBy(() -> completions.handle(tenant, id, claim.fencingToken(), -1));
        assertThat(completions.handle(UUID.randomUUID(), id, claim.fencingToken(), 7)).isFalse();
        assertThat(JSON.readValue(get(path).body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "RUNNING", null));
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 7)).isTrue();
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 7)).isFalse();
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 99)).isFalse();

        app.close();
        start(tenant);
        var response = get(path);
        assertThat(response.statusCode()).isEqualTo(200);
        var result = new JobPayload(id, "sample-pdf", "SUCCEEDED", 7);
        assertThat(JSON.readValue(response.body(), JobPayload.class)).isEqualTo(result);
        assertThat(JSON.readValue(post("complete", PDF).body(), JobPayload.class)).isEqualTo(result);
        assertThat(JSON.readTree(response.body()).has("tenantId")).isFalse();

        app.close();
        start(UUID.randomUUID());
        assertThat(get(path).statusCode()).isEqualTo(404);
    }

    @Test
    void runningImageAndMissingJobCannotAcceptPdfResults() throws Exception {
        UUID id = JSON.readValue(post("image", IMAGE).body(), JobPayload.class).id();
        var claim = app.getBean(ClaimJobHandler.class).handle().orElseThrow();
        assertThat(claim.job().id()).isEqualTo(id);
        var completions = app.getBean(CompletePdfJobHandler.class);
        assertThat(completions.handle(tenant, UUID.randomUUID(), claim.fencingToken(), 3)).isFalse();
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 3)).isFalse();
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
        assertThat(completions.handle(tenant, id, 7, 3)).isFalse();
        assertThatIllegalArgumentException().isThrownBy(() -> completions.handle(tenant, id, 0, 3));

        assertThat(claims.handle()).isEmpty();
        assertThat(claims.handlePdf()).isEmpty();
        expireLease(id);
        assertThat(completions.handle(tenant, id, 8, 3)).isFalse();
        assertThat(JSON.readValue(get(JOBS + "/" + id).body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "RUNNING", null));

        var next = claims.handlePdf().orElseThrow();
        assertThat(next.job().id()).isEqualTo(id);
        assertThat(next.job().tenantId()).isEqualTo(tenant);
        assertThat(next.fencingToken()).isEqualTo(9);
        assertThat(completions.handle(tenant, id, claim.fencingToken(), 3)).isFalse();
        assertThat(completions.handle(UUID.randomUUID(), id, next.fencingToken(), 2)).isFalse();
        assertThat(completions.handle(tenant, id, next.fencingToken(), 2)).isTrue();
        assertThat(claims.handle()).isEmpty();
        assertThat(JSON.readValue(get(JOBS + "/" + id).body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "SUCCEEDED", 2));
    }

    private void expireLease(UUID id) {
        assertThat(sql().update("UPDATE jobs SET lease_expires_at = clock_timestamp() WHERE id = ?", id))
                .isOne();
    }

    @Test
    void concurrentReclaimSkipsLockedJobAndFencesWaitingReport() throws Exception {
        post("reclaim", PDF);
        var claims = app.getBean(ClaimJobHandler.class);
        var original = claims.handlePdf().orElseThrow();
        UUID id = original.job().id();
        expireLease(id);

        var waiting = app.getBean(TransactionTemplate.class).execute(status -> {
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
            return startBlockedReport(original);
        });

        assertThat(waiting.get(5, TimeUnit.SECONDS)).isFalse();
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
            boolean firstWon = first.get(10, TimeUnit.SECONDS);
            assertThat(second.get(10, TimeUnit.SECONDS)).isNotEqualTo(firstWon);
            assertThat(JSON.readValue(get(JOBS + "/" + id).body(), JobPayload.class))
                    .isEqualTo(new JobPayload(id, "sample-pdf", "SUCCEEDED", firstWon ? 3 : 8));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void waitingReportWinsOnlyIfFirstTransactionRollsBack(boolean rollback) throws Exception {
        post("waiting-report", PDF);
        var claim = app.getBean(ClaimJobHandler.class).handle().orElseThrow();
        Job job = claim.job();
        var completions = app.getBean(CompletePdfJobHandler.class);
        var transactions = app.getBean(TransactionTemplate.class);

        var waiting = transactions.execute(status -> {
            assertThat(completions.handle(job.tenantId(), job.id(), claim.fencingToken(), 3)).isTrue();
            var report = startBlockedReport(claim);
            if (rollback) {
                status.setRollbackOnly();
            }
            return report;
        });

        assertThat(waiting.get(5, TimeUnit.SECONDS)).isEqualTo(rollback);
        assertThat(JSON.readValue(get(JOBS + "/" + job.id()).body(), JobPayload.class))
                .isEqualTo(new JobPayload(job.id(), "sample-pdf", "SUCCEEDED", rollback ? 8 : 3));
    }

    @Test
    void reportCannotOutwaitItsLease() throws Exception {
        post("blocked", PDF);
        var claim = app.getBean(ClaimJobHandler.class).handlePdf().orElseThrow();
        var jdbc = sql();
        jdbc.update("UPDATE jobs SET lease_expires_at = clock_timestamp() + interval '3 seconds'");
        var waiting = app.getBean(TransactionTemplate.class).execute(status -> {
            jdbc.queryForObject("SELECT id FROM jobs FOR UPDATE", UUID.class);
            var report = startBlockedReport(claim);
            String expired = "SELECT lease_expires_at <= clock_timestamp() FROM jobs";
            assertThat(jdbc.queryForObject(expired, Boolean.class)).isFalse();
            await().atMost(Duration.ofSeconds(5)).until(() -> jdbc.queryForObject(expired, Boolean.class));
            return report;
        });
        assertThat(waiting.get(5, TimeUnit.SECONDS)).isFalse();
    }

    private CompletableFuture<Boolean> startBlockedReport(JobClaim claim) {
        var jdbc = sql();
        Job job = claim.job();
        var completions = app.getBean(CompletePdfJobHandler.class);
        int holder = jdbc.queryForObject("SELECT pg_backend_pid()", Integer.class);
        var report = CompletableFuture.supplyAsync(() ->
                completions.handle(job.tenantId(), job.id(), claim.fencingToken(), 8));
        await().atMost(Duration.ofSeconds(5)).until(() -> jdbc.queryForObject("""
                SELECT EXISTS (
                    SELECT FROM pg_stat_activity
                    WHERE ? = ANY(pg_blocking_pids(pid))
                )
                """, Boolean.class, holder));
        return report;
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

        app.getBean(TransactionTemplate.class).executeWithoutResult(status -> {
            sql().execute("SET LOCAL search_path TO upgrade");
            var claims = app.getBean(ClaimJobHandler.class);
            var recovered = claims.handlePdf().orElseThrow();
            assertThat(recovered.job().id()).isEqualTo(legacy);
            assertThat(recovered.fencingToken()).isOne();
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
        assertThat(worker().completePdfJob(report).getOutcome()).isEqualTo(Outcome.NOT_APPLIED);
        var conflict = report.toBuilder().setPageCount(99).build();
        assertThat(worker().completePdfJob(conflict).getOutcome()).isEqualTo(Outcome.NOT_APPLIED);
        var result = get(path);
        assertThat(result.statusCode()).isEqualTo(200);
        assertThat(JSON.readValue(result.body(), JobPayload.class))
                .isEqualTo(new JobPayload(id, "sample-pdf", "SUCCEEDED", 7));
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
