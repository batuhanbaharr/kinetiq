package io.kinetiq;

import java.net.ConnectException;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

import io.grpc.ManagedChannelBuilder;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import io.grpc.stub.StreamObserver;
import io.kinetiq.worker.v1.*;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

class PdfWorkflowIT {
    private static final JsonMapper JSON = new JsonMapper();
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(3);
    private static final String TOPIC = "kinetiq.jobs.v1";
    private final String tenant = UUID.randomUUID().toString();

    private record Job(UUID id, String fixtureId, String state, Integer pageCount, String retryAt) {}

    private record Submission(Job job, HttpRequest lookup) {}

    @Test
    void processesBundledPdf() throws Exception {
        runWorkflow(false, null);
    }

    @Test
    void replacementRecoversAfterWorkerCrash() throws Exception {
        runWorkflow(true, null);
    }

    @Test
    @Timeout(180)
    void publishesAfterOutageAndRedeliversAfterFailedPublicationMark() throws Exception {
        try (var kafka = new KafkaContainer("apache/kafka:4.4.0")
                .withEnv("KAFKA_AUTO_CREATE_TOPICS_ENABLE", "false")) {
            kafka.start();
            try (var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
                admin.createTopics(List.of(new NewTopic(TOPIC, 3, (short) 1))).all().get(15, TimeUnit.SECONDS);
            }
            kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
            try {
                verifyReporting(kafka);
            } finally {
                if (kafka.getCurrentContainerInfo().getState().getPaused()) {
                    kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
                }
            }
        }
    }

    private void verifyReporting(KafkaContainer kafka) throws Exception {
        try (var db = new PostgreSQLContainer("postgres:16");
             var client = HttpClient.newBuilder().connectTimeout(REQUEST_TIMEOUT).build()) {
            db.start();
            int port;
            try (var socket = new ServerSocket(0, 1, InetAddress.getByName("127.0.0.1"))) {
                port = socket.getLocalPort();
            }
            var summary = get(URI.create("http://127.0.0.1:" + port + "/api/v1/reports/summary"));
            var reporting = application("reporting-service", 0);
            var env = reporting.environment();
            env.put("SPRING_PROFILES_ACTIVE", "dev");
            env.put("SERVER_PORT", Integer.toString(port));
            env.put("KINETIQ_TENANT_ID", tenant);
            env.put("SPRING_DATASOURCE_URL", db.getJdbcUrl());
            env.put("SPRING_DATASOURCE_USERNAME", db.getUsername());
            env.put("SPRING_DATASOURCE_PASSWORD", db.getPassword());
            env.put("KINETIQ_KAFKA_BOOTSTRAP_SERVERS", kafka.getBootstrapServers());
            env.put("KINETIQ_CONSUMER_ENABLED", "false");
            try (var paused = new Service(reporting.start())) {
                assertReport(paused, client, summary, 0, 0);
                runWorkflow(false, kafka);
                assertReport(paused, client, summary, 0, 0);
            }

            env.put("KINETIQ_CONSUMER_ENABLED", "true");
            try (var active = new Service(reporting.start());
                 var admin = Admin.create(Map.of("bootstrap.servers", kafka.getBootstrapServers()))) {
                assertReport(active, client, summary, 1, 2);
                // A correct total after just the first record could hide a stuck consumer.
                await("reporting consumed both deliveries").atMost(Duration.ofSeconds(30)).until(() -> {
                    active.checkRunning();
                    var offsets = admin.listConsumerGroupOffsets("kinetiq-reporting-v1")
                            .partitionsToOffsetAndMetadata().get(5, TimeUnit.SECONDS);
                    if (offsets.size() != 1) {
                        return false;
                    }
                    var committed = offsets.entrySet().iterator().next();
                    if (committed.getValue().offset() < 2) {
                        return false;
                    }
                    System.out.printf("Reporting %s next=%d%n", committed.getKey(), committed.getValue().offset());
                    return true;
                });
                assertReport(active, client, summary, 1, 2);
            }
            try (var restarted = new Service(reporting.start())) {
                assertReport(restarted, client, summary, 1, 2);
            }
        }
    }

    private static void assertReport(Service service, HttpClient client, HttpRequest summary, int jobs, int pages) {
        var expected = JSON.readTree("{\"completedJobs\":%d,\"totalPages\":%d}".formatted(jobs, pages));
        await("reporting summary").atMost(Duration.ofSeconds(30)).ignoreException(ConnectException.class)
                .until(() -> {
                    service.checkRunning();
                    var response = client.send(summary, HttpResponse.BodyHandlers.ofString());
                    assertEquals(200, response.statusCode(), response.body());
                    return expected.equals(JSON.readTree(response.body()));
                });
        System.out.printf("Reporting pid=%d summary=%s%n", service.process().pid(), expected);
    }

    private void runWorkflow(boolean crash, KafkaContainer kafka) throws Exception {
        try (var db = new PostgreSQLContainer("postgres:16");
             var client = HttpClient.newBuilder().connectTimeout(REQUEST_TIMEOUT).build()) {
            db.start();
            int httpPort;
            int grpcPort;
            // Keep both sockets open until we have two distinct loopback ports.
            var loopback = InetAddress.getByName("127.0.0.1");
            try (var http = new ServerSocket(0, 1, loopback);
                 var grpc = new ServerSocket(0, 1, loopback)) {
                httpPort = http.getLocalPort();
                grpcPort = grpc.getLocalPort();
            }

            var base = URI.create("http://127.0.0.1:" + httpPort);
            var server = application("job-service", grpcPort);
            var env = server.environment();
            env.put("SPRING_PROFILES_ACTIVE", "dev");
            env.put("SERVER_PORT", Integer.toString(httpPort));
            env.put("KINETIQ_TENANT_ID", tenant);
            env.put("SPRING_DATASOURCE_URL", db.getJdbcUrl());
            env.put("SPRING_DATASOURCE_USERNAME", db.getUsername());
            env.put("SPRING_DATASOURCE_PASSWORD", db.getPassword());
            env.put("KINETIQ_RELAY_ENABLED", Boolean.toString(kafka != null));
            if (kafka != null) {
                env.put("KINETIQ_KAFKA_BOOTSTRAP_SERVERS", kafka.getBootstrapServers());
            }

            try (var jobs = new Service(server.start())) {
                var health = get(base.resolve("/actuator/health"));
                await("Job Service health").atMost(Duration.ofSeconds(60))
                        .ignoreException(ConnectException.class)
                        .until(() -> {
                            jobs.checkRunning();
                            var response = client.send(health, HttpResponse.BodyHandlers.ofString());
                            return response.statusCode() == 200
                                    && JSON.readTree(response.body()).path("status").asString().equals("UP");
                        });

                var submission = submit(client, base);
                var job = submission.job();
                var lookup = submission.lookup();
                if (crash) {
                    crashBeforeCompletion(grpcPort, job);
                    assertEquals(new Job(job.id(), "sample-pdf", "RUNNING", null, null), read(client, lookup));
                    verifyExecution(db, job.id(), 1, "RUNNING");
                }
                try (var worker = new Service(application("worker-service", grpcPort).start())) {
                    var completed = await("PDF completion").pollInterval(Duration.ofMillis(200))
                            .atMost(Duration.ofSeconds(crash ? 90 : 30)).until(() -> {
                                jobs.checkRunning();
                                worker.checkRunning();
                                return read(client, lookup);
                            }, current -> "SUCCEEDED".equals(current.state()));
                    assertEquals(new Job(job.id(), "sample-pdf", "SUCCEEDED", 2, null), completed);
                    verifyExecution(db, job.id(), crash ? 2 : 1, "SUCCEEDED");
                }
                if (kafka != null) {
                    verifyPublication(db, kafka, job.id(), env.get("KINETIQ_TENANT_ID"));
                }
            }
        }
    }

    private static void verifyPublication(PostgreSQLContainer db, KafkaContainer kafka, UUID jobId, String tenant)
            throws Exception {
        try (var connection = DriverManager.getConnection(db.getJdbcUrl(), db.getUsername(), db.getPassword());
             var sql = connection.createStatement()) {
            sql.setQueryTimeout(5);
            await("failed send during outage").atMost(Duration.ofSeconds(25)).until(() -> {
                try (var row = sql.executeQuery("""
                        SELECT failed_attempts FROM job_succeeded_outbox WHERE published_at IS NULL
                        """)) {
                    return row.next() && row.getInt(1) > 0;
                }
            });
            String payload;
            try (var row = sql.executeQuery("SELECT event_id, payload::text AS payload FROM job_succeeded_outbox")) {
                assertTrue(row.next());
                payload = row.getString("payload");
                var event = JSON.readTree(payload);
                assertEquals("JobSucceeded", event.path("eventType").asString());
                assertEquals(1, event.path("schemaVersion").intValue());
                assertEquals(row.getString("event_id"), event.path("eventId").asString());
                assertEquals(jobId.toString(), event.path("jobId").asString());
                assertEquals(tenant, event.path("tenantId").asString());
                assertEquals(2, event.path("pageCount").intValue());
                assertFalse(row.next());
            }

            // Sequence increments survive rollback. Reject just the first post-ack UPDATE.
            sql.execute("CREATE SEQUENCE publication_marks");
            sql.execute("""
                    ALTER TABLE job_succeeded_outbox ADD CONSTRAINT fail_first_mark
                    CHECK (CASE WHEN published_at IS NULL THEN true ELSE nextval('publication_marks') > 1 END)
                    """);
            kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
            verifyDeliveries(kafka.getBootstrapServers(), jobId, payload);
            await("publication recorded").atMost(Duration.ofSeconds(10)).until(() -> {
                try (var row = sql.executeQuery("""
                        SELECT failed_attempts FROM job_succeeded_outbox WHERE published_at IS NOT NULL
                        """)) {
                    return row.next() && row.getInt(1) >= 2;
                }
            });
            try (var row = sql.executeQuery("SELECT last_value FROM publication_marks")) {
                assertTrue(row.next());
                assertEquals(2, row.getLong(1));
            }
        }
    }

    private static void verifyDeliveries(String bootstrap, UUID jobId, String payload) {
        try (var consumer = new KafkaConsumer<>(Map.of(
                "bootstrap.servers", bootstrap, "group.id", "pdf-workflow",
                "auto.offset.reset", "earliest", "enable.auto.commit", false
        ), new StringDeserializer(), new StringDeserializer())) {
            consumer.subscribe(List.of(TOPIC));
            var records = new ArrayList<ConsumerRecord<String, String>>();
            await("two deliveries").pollInSameThread().atMost(Duration.ofSeconds(60)).until(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(records::add);
                return records.size() >= 2;
            });
            for (var record : records) {
                System.out.printf("Kafka key=%s partition=%d offset=%d value=%s%n",
                        record.key(), record.partition(), record.offset(), record.value());
                assertEquals(jobId.toString(), record.key());
                assertEquals(payload, record.value());
            }
            assertEquals(records.getFirst().partition(), records.get(1).partition());
            assertTrue(records.getFirst().offset() < records.get(1).offset());
        }
    }

    private static Submission submit(HttpClient client, URI base) throws Exception {
        var submit = HttpRequest.newBuilder(base.resolve("/api/v1/jobs"))
                .timeout(REQUEST_TIMEOUT)
                .header("Content-Type", "application/json")
                .header("Idempotency-Key", "pdf-workflow")
                .POST(HttpRequest.BodyPublishers.ofString("{\"fixtureId\":\"sample-pdf\"}"))
                .build();
        var accepted = client.send(submit, HttpResponse.BodyHandlers.ofString());
        assertEquals(202, accepted.statusCode(), accepted.body());
        var job = JSON.readValue(accepted.body(), Job.class);
        assertNotNull(job.id());
        var location = accepted.headers().firstValue("Location").orElseThrow();
        assertEquals("/api/v1/jobs/" + job.id(), location);

        return new Submission(job, get(base.resolve(location)));
    }

    private static Job read(HttpClient client, HttpRequest lookup) throws Exception {
        var result = client.send(lookup, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, result.statusCode(), result.body());
        return JSON.readValue(result.body(), Job.class);
    }

    // Forward real claims. Hold the first completion at the network boundary so even
    // a very fast PDF cannot commit before the test kills its worker.
    private static void crashBeforeCompletion(int grpcPort, Job job) throws Exception {
        var channel = ManagedChannelBuilder.forAddress("127.0.0.1", grpcPort).usePlaintext().disableRetry().build();
        var completion = new CompletableFuture<CompletePdfJobRequest>();
        var gate = new PdfWorkerServiceGrpc.PdfWorkerServiceImplBase() {
            @Override
            public void claimPdfJob(ClaimPdfJobRequest request, StreamObserver<ClaimPdfJobResponse> observer) {
                PdfWorkerServiceGrpc.newStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS)
                        .claimPdfJob(request, observer);
            }

            @Override
            public void renewPdfLease(RenewPdfLeaseRequest request, StreamObserver<RenewPdfLeaseResponse> observer) {
                PdfWorkerServiceGrpc.newStub(channel).withDeadlineAfter(5, TimeUnit.SECONDS)
                        .renewPdfLease(request, observer);
            }

            @Override
            public void completePdfJob(CompletePdfJobRequest request, StreamObserver<CompletePdfJobResponse> observer) {
                completion.complete(request);
            }
        };
        var proxy = NettyServerBuilder.forAddress(new InetSocketAddress("127.0.0.1", 0)).addService(gate).build();
        try {
            proxy.start();
            var process = application("worker-service", proxy.getPort())
                    .redirectOutput(Path.of("target", "crashed-worker.log").toFile());
            try (var first = new Service(process.start())) {
                var report = completion.get(30, TimeUnit.SECONDS);
                assertEquals(job.id().toString(), report.getJobId());
                assertEquals(1, report.getFencingToken());
                assertEquals(2, report.getPageCount());
                first.checkRunning();
                first.process().destroyForcibly();
                assertTrue(first.process().waitFor(5, TimeUnit.SECONDS), "First worker survived forced termination");
            }
        } finally {
            proxy.shutdownNow();
            channel.shutdownNow();
            assertTrue(proxy.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(channel.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    private static void verifyExecution(PostgreSQLContainer db, UUID id, int expected, String state)
            throws Exception {
        try (var connection = DriverManager.getConnection(db.getJdbcUrl(), db.getUsername(), db.getPassword());
             var statement = connection.prepareStatement("""
                     SELECT attempts, fencing_token, lease_expires_at, state FROM jobs WHERE id = ?
                     """)) {
            statement.setObject(1, id);
            try (var row = statement.executeQuery()) {
                assertTrue(row.next());
                assertEquals(expected, row.getInt("attempts"));
                assertEquals(expected, row.getLong("fencing_token"));
                System.out.printf("Job %s state=%s attempts=%d token=%d lease=%s%n", id,
                        row.getString("state"), row.getInt("attempts"), row.getLong("fencing_token"),
                        row.getString("lease_expires_at"));
                assertEquals(state, row.getString("state"));
            }
        }
    }

    private static HttpRequest get(URI uri) {
        return HttpRequest.newBuilder(uri).timeout(REQUEST_TIMEOUT).GET().build();
    }

    private static ProcessBuilder application(String name, int grpcPort) {
        var java = Path.of(System.getProperty("java.home"), "bin", "java");
        var jar = Path.of(System.getProperty("services"), name, "target",
                name + "-" + System.getProperty("revisionUnderTest") + ".jar");
        var builder = new ProcessBuilder(java.toString(), "-jar", jar.toString());
        builder.environment().put("KINETIQ_GRPC_PORT", Integer.toString(grpcPort));
        return builder.redirectErrorStream(true).redirectOutput(Path.of("target", name + ".log").toFile());
    }

    private record Service(Process process) implements AutoCloseable {
        void checkRunning() {
            if (!process.isAlive()) {
                throw new IllegalStateException("Service " + process.pid() + " exited with " + process.exitValue());
            }
        }

        @Override
        public void close() throws InterruptedException {
            process.destroy();
            try {
                if (!process.waitFor(15, TimeUnit.SECONDS)) {
                    process.destroyForcibly();
                    assertTrue(process.waitFor(5, TimeUnit.SECONDS), "Could not stop " + process.pid());
                }
            } catch (InterruptedException interrupted) {
                process.destroyForcibly();
                throw interrupted;
            }
        }
    }
}
