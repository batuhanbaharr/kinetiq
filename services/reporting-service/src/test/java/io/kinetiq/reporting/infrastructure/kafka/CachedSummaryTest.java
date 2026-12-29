package io.kinetiq.reporting.infrastructure.kafka;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;
import java.util.UUID;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.stream.IntStream;

import javax.sql.DataSource;

import io.kinetiq.reporting.ReportingServiceApplication;
import io.kinetiq.reporting.infrastructure.redis.SummaryCache;
import io.kinetiq.reporting.projection.SuccessfulJobs.Summary;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.boot.web.server.servlet.context.ServletWebServerApplicationContext;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.postgresql.PostgreSQLContainer;
import tools.jackson.databind.json.JsonMapper;

import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Assertions.*;

@Testcontainers
@Timeout(60)
class CachedSummaryTest {
    @Container
    static final GenericContainer<?> redis = new GenericContainer<>("redis:8.2.13-alpine").withExposedPorts(6379);
    @Container
    static final PostgreSQLContainer db = new PostgreSQLContainer("postgres:16");

    private final UUID tenant = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();
    private final String key = "kinetiq:summary:v1:" + tenant;
    private final HttpClient client = HttpClient.newHttpClient();
    private final JsonMapper json = new JsonMapper();
    private ServletWebServerApplicationContext app;
    private StringRedisTemplate template;
    private MeterRegistry meters;

    @BeforeEach
    void start() {
        app = (ServletWebServerApplicationContext) new SpringApplicationBuilder(ReportingServiceApplication.class)
                .profiles("dev").run("--server.port=0", "--kinetiq.tenant-id=" + tenant,
                        "--kinetiq.consumer.enabled=false", "--kinetiq.cache.enabled=true",
                        "--spring.data.redis.host=" + redis.getHost(), "--spring.data.redis.port=" + redis.getMappedPort(6379),
                        "--spring.datasource.url=" + db.getJdbcUrl(), "--spring.datasource.username=" + db.getUsername(),
                        "--spring.datasource.password=" + db.getPassword());
        template = app.getBean(StringRedisTemplate.class);
        meters = app.getBean(MeterRegistry.class);
    }

    @AfterEach
    void stop() {
        client.close();
        app.close();
    }

    private Summary request() throws Exception {
        var url = "http://127.0.0.1:" + app.getWebServer().getPort() + "/api/v1/reports/summary?tenantId=" + other;
        var request = HttpRequest.newBuilder(URI.create(url)).header("X-Tenant-Id", other.toString())
                .timeout(Duration.ofSeconds(12)).GET().build();
        var result = client.send(request, HttpResponse.BodyHandlers.ofString());
        assertEquals(200, result.statusCode(), result.body());
        return json.readValue(result.body(), Summary.class);
    }

    private double queries() {
        return meters.get("kinetiq.summary.queries").counter().count();
    }

    @Test
    void expiryRevealsCommittedKafkaFactOnceDespiteReplay() throws Exception {
        var cache = app.getBean(SummaryCache.class);
        cache.populate(other, new Summary(5, 10));
        assertEquals(new Summary(5, 10), cache.read(other).summary());
        assertEquals(new Summary(0, 0), request());
        assertEquals(tenant + ":0:0", template.opsForValue().get(key));
        long ttlMillis = template.getExpire(key, TimeUnit.MILLISECONDS);
        assertTrue(ttlMillis > 0 && ttlMillis <= Duration.ofSeconds(3).toMillis());
        String id = UUID.randomUUID().toString();
        String value = """
                {"eventId":"%s","jobId":"%s","tenantId":"%s","occurredAt":"2026-01-02T03:04:05Z",
                 "pageCount":2,"eventType":"JobSucceeded","schemaVersion":1}
                """.formatted(UUID.randomUUID(), id, tenant);
        var record = new ConsumerRecord<>("kinetiq.jobs.v1", 0, 1, id, value);
        var listener = app.getBean(JobSucceededListener.class);
        listener.onRecord(record);
        listener.onRecord(record);
        assertEquals(1, meters.get("kinetiq.projection.duplicates").counter().count());
        assertEquals(new Summary(0, 0), request());
        assertEquals(1, queries());
        await().atMost(Duration.ofSeconds(6)).until(() -> !template.hasKey(key));
        assertEquals(new Summary(1, 2), request());
        assertEquals(new Summary(1, 2), request());
        assertEquals(2, queries());
    }

    @Test
    void rejectsMalformedOverflowImpossibleAndWrongTenantValues() throws Exception {
        for (String value : new String[]{"garbage", tenant + ":9999999999999999999:0", tenant + ":4:2", other + ":3:6"}) {
            template.opsForValue().set(key, value, Duration.ofSeconds(30));
            assertEquals(new Summary(0, 0), request());
        }
        assertEquals(4, queries());
        assertEquals(4, meters.get("kinetiq.redis.errors").tag("operation", "decode").counter().count());
    }

    @Test
    void concurrentColdReadersShareOneBlockedSqlQuery() throws Exception {
        try (var pool = Executors.newFixedThreadPool(8);
             var lock = app.getBean(DataSource.class).getConnection();
             var statement = lock.createStatement()) {
            lock.setAutoCommit(false);
            statement.execute("LOCK TABLE successful_jobs IN ACCESS EXCLUSIVE MODE");
            var results = IntStream.range(0, 8).mapToObj(i -> pool.submit(this::request)).toList();
            try {
                await().atMost(Duration.ofSeconds(8)).until(() -> {
                    var joined = meters.find("kinetiq.summary.coalesced").counter();
                    return queries() == 1 && joined != null && joined.count() == 7;
                });
            } finally {
                lock.rollback();
            }
            for (var result : results) {
                assertEquals(new Summary(0, 0), result.get(5, TimeUnit.SECONDS));
            }
            assertEquals(1, queries());
        }
    }

    @Test
    void commandTimeoutFallsBackAndLaterRequestsCanHitAgain() throws Exception {
        assertFalse(template.hasKey(key));
        redis.getDockerClient().pauseContainerCmd(redis.getContainerId()).exec();
        try {
            assertEquals(new Summary(0, 0), request());
            assertEquals(1, meters.get("kinetiq.redis.errors").tag("operation", "get").counter().count());
        } finally {
            redis.getDockerClient().unpauseContainerCmd(redis.getContainerId()).exec();
        }
        await().atMost(Duration.ofSeconds(8)).until(() -> {
            request();
            return template.hasKey(key);
        });
        double before = queries();
        assertEquals(new Summary(0, 0), request());
        assertEquals(before, queries());
    }

    @Test
    void failedPopulationUnderMemoryPressureStillReturnsTheProjection() throws Exception {
        assertFalse(template.hasKey(key));
        try {
            assertEquals("OK", redis.execInContainer("redis-cli", "CONFIG", "SET", "maxmemory", "1").getStdout().trim());
            assertEquals(new Summary(0, 0), request());
            assertEquals(1, queries());
            assertEquals(1, meters.get("kinetiq.redis.errors").tag("operation", "set").counter().count());
            assertFalse(template.hasKey(key));
        } finally {
            redis.execInContainer("redis-cli", "CONFIG", "SET", "maxmemory", "0");
        }
    }
}
