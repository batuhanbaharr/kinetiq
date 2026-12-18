package io.kinetiq;

import java.net.ConnectException;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.file.Path;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.TimeUnit;

import org.junit.jupiter.api.Test;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

class PdfWorkflowIT {
    private static final JsonMapper JSON = new JsonMapper();
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(3);

    private record Job(UUID id, String fixtureId, String state, Integer pageCount) {}

    @Test
    void processesBundledPdf() throws Exception {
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
            env.put("KINETIQ_TENANT_ID", UUID.randomUUID().toString());
            env.put("SPRING_DATASOURCE_URL", db.getJdbcUrl());
            env.put("SPRING_DATASOURCE_USERNAME", db.getUsername());
            env.put("SPRING_DATASOURCE_PASSWORD", db.getPassword());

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

                try (var worker = new Service(application("worker-service", grpcPort).start())) {
                    verifyPdf(client, base, jobs, worker);
                }
            }
        }
    }

    private static void verifyPdf(HttpClient client, URI base, Service jobs, Service worker) throws Exception {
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

        var lookup = get(base.resolve(location));
        var completed = await("PDF completion").pollInterval(Duration.ofMillis(200))
                .atMost(Duration.ofSeconds(30)).until(() -> {
                    jobs.checkRunning();
                    worker.checkRunning();
                    var result = client.send(lookup, HttpResponse.BodyHandlers.ofString());
                    assertEquals(200, result.statusCode(), result.body());
                    return JSON.readValue(result.body(), Job.class);
                }, current -> "SUCCEEDED".equals(current.state()));
        assertEquals(new Job(job.id(), "sample-pdf", "SUCCEEDED", 2), completed);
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
