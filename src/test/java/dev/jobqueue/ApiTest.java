package dev.jobqueue;

import org.junit.jupiter.api.Test;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.server.LocalServerPort;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/** End-to-end through HTTP: the full Spring app, with its in-process worker, against real Postgres. */
@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT, properties = {
        // Own queue, so this context's worker never touches jobs from other test classes.
        "jobqueue.worker.queues=api-test",
        "jobqueue.worker.poll-interval=20ms",
        "jobqueue.retry.base-delay=10ms",
        "jobqueue.retry.max-delay=50ms",
})
@DirtiesContext
class ApiTest {

    @DynamicPropertySource
    static void database(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", TestDatabase::jdbcUrl);
        registry.add("spring.datasource.username", () -> "postgres");
        registry.add("spring.datasource.password", () -> "postgres");
    }

    @LocalServerPort
    int port;

    private final HttpClient http = HttpClient.newHttpClient();
    private final JsonMapper json = JsonMapper.builder().build();

    @Test
    void enqueueRunAndInspectAJob() throws Exception {
        HttpResponse<String> created = post("/api/jobs", """
                {"type": "simulated", "queue": "api-test", "payload": {"durationMs": 1}}""");
        assertThat(created.statusCode()).isEqualTo(201);
        long id = json.readTree(created.body()).get("id").asLong();

        JsonNode detail = awaitStatus(id, "SUCCEEDED");
        assertThat(detail.get("attempts")).hasSize(1);
        assertThat(detail.get("attempts").get(0).get("outcome").asString()).isEqualTo("SUCCEEDED");
    }

    @Test
    void idempotentEnqueueReturnsTheExistingJob() throws Exception {
        String body = """
                {"type": "log", "queue": "api-test", "idempotencyKey": "api-test-key-1"}""";
        HttpResponse<String> first = post("/api/jobs", body);
        HttpResponse<String> second = post("/api/jobs", body);

        assertThat(first.statusCode()).isEqualTo(201);
        assertThat(second.statusCode()).isEqualTo(200);
        assertThat(json.readTree(second.body()).get("id").asLong())
                .isEqualTo(json.readTree(first.body()).get("id").asLong());
    }

    @Test
    void permanentFailureLandsInDeadLetterQueueAndCanBeReplayed() throws Exception {
        long id = json.readTree(post("/api/jobs", """
                {"type": "simulated", "queue": "api-test", "payload": {"permanent": true}}""").body()).get("id").asLong();
        awaitStatus(id, "DEAD");

        JsonNode dlq = json.readTree(get("/api/dead-letter?queue=api-test").body());
        boolean listed = false;
        for (JsonNode j : dlq) {
            listed |= j.get("id").asLong() == id;
        }
        assertThat(listed).isTrue();

        HttpResponse<String> replay = post("/api/dead-letter/" + id + "/replay?additionalAttempts=1", "");
        assertThat(replay.statusCode()).isEqualTo(200);
        awaitStatus(id, "DEAD"); // still a permanent failure, so it dies again
        assertThat(post("/api/dead-letter/999999/replay", "").statusCode()).isEqualTo(404);
    }

    @Test
    void batchEnqueueAndStats() throws Exception {
        HttpResponse<String> batch = post("/api/jobs/batch", """
                {"jobs": [{"type": "log", "queue": "api-test"}, {"type": "log", "queue": "api-test"}]}""");
        assertThat(batch.statusCode()).isEqualTo(201);
        assertThat(json.readTree(batch.body()).get("created").asInt()).isEqualTo(2);

        JsonNode stats = json.readTree(get("/api/stats").body());
        assertThat(stats.has("byStatus")).isTrue();
        assertThat(stats.get("workers").size()).isGreaterThanOrEqualTo(1);
    }

    @Test
    void validationErrorsAreRejected() throws Exception {
        assertThat(post("/api/jobs", "{\"payload\": {}}").statusCode()).isEqualTo(400);
        assertThat(post("/api/jobs", "{\"type\": \"x\", \"maxAttempts\": 0}").statusCode()).isEqualTo(400);
        assertThat(get("/api/jobs/987654321").statusCode()).isEqualTo(404);
    }

    private JsonNode awaitStatus(long id, String status) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(15).toNanos();
        JsonNode detail = null;
        while (System.nanoTime() < deadline) {
            detail = json.readTree(get("/api/jobs/" + id).body());
            if (status.equals(detail.get("job").get("status").asString())) {
                return detail;
            }
            Thread.sleep(50);
        }
        throw new AssertionError("job " + id + " never reached " + status + ": " + detail);
    }

    private HttpResponse<String> post(String path, String body) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path))
                .header("Content-Type", "application/json")
                .POST(HttpRequest.BodyPublishers.ofString(body)).build(), HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> get(String path) throws Exception {
        return http.send(HttpRequest.newBuilder(URI.create("http://localhost:" + port + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }
}
