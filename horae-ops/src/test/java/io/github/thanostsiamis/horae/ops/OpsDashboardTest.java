package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import io.github.thanostsiamis.horae.core.InMemoryFailureStore;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class OpsDashboardTest {

    private Horae horae;
    private FailureStore failureStore;
    private OpsDashboard dashboard;
    private HttpClient client;
    private String base;

    @BeforeEach
    void setUp() {
        failureStore = new InMemoryFailureStore();
        horae = DefaultHorae.builder().failureStore(failureStore).build();
        horae.schedule(JobDefinition.named("dashboard-job").running(context -> { }).build(),
                Once.at(ScheduleId.of("dashboard-schedule"), Instant.parse("2030-01-01T00:00:00Z")),
                MisfirePolicy.FIRE_ONCE_NOW);
        horae.start();
        dashboard = new OpsDashboard(
                new DefaultOpsService(horae, failureStore, null, null, java.time.Clock.systemUTC()),
                "127.0.0.1", 0, null);
        dashboard.start();
        client = HttpClient.newHttpClient();
        base = "http://127.0.0.1:" + dashboard.port();
    }

    @AfterEach
    void tearDown() {
        dashboard.close();
        horae.close();
    }

    private HttpResponse<String> get(String path) throws IOException, InterruptedException {
        return client.send(HttpRequest.newBuilder(URI.create(base + path)).GET().build(),
                HttpResponse.BodyHandlers.ofString());
    }

    private HttpResponse<String> post(String path) throws IOException, InterruptedException {
        return client.send(HttpRequest.newBuilder(URI.create(base + path))
                .POST(HttpRequest.BodyPublishers.noBody()).build(), HttpResponse.BodyHandlers.ofString());
    }

    private void addDeadLetter(String deadId) {
        failureStore.deadLetter(new DeadLetterEntry(deadId, JobId.of("dashboard-job"),
                ScheduleId.of("dashboard-schedule"), "idem-" + deadId, "boom", 3,
                "MAX_ATTEMPTS", Instant.now(), Instant.now().plusSeconds(60)));
    }

    @Test
    void nonLoopbackDashboardRequiresToken() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                new OpsDashboard(
                        new DefaultOpsService(horae, failureStore, null, null, java.time.Clock.systemUTC()),
                        "0.0.0.0", 8080, null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("token");
    }

    @Test
    void healthReportsUpAndCounts() throws Exception {
        HttpResponse<String> response = get("/health");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
                value -> assertThat(value).startsWith("application/json"));
        assertThat(response.body()).contains("\"status\":\"UP\"")
                .contains("\"schedules\":1")
                .contains("\"deadLetters\":0");
    }

    @Test
    void schedulesEndpointListsRegisteredSchedules() throws Exception {
        HttpResponse<String> response = get("/api/schedules");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("dashboard-schedule")
                .contains("dashboard-job")
                .contains("\"paused\":false")
                .contains("2030-01-01T00:00:00Z");
    }

    @Test
    void deadLettersEndpointListsDeadLetters() throws Exception {
        addDeadLetter("dead-1");
        HttpResponse<String> response = get("/api/dead-letters");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains("\"deadId\":\"dead-1\"")
                .contains("\"attempts\":3")
                .contains("MAX_ATTEMPTS");
    }

    @Test
    void replayEndpointAcceptsThenRejectsUnknownDeadLetter() throws Exception {
        addDeadLetter("dead-2");
        HttpResponse<String> accepted = post("/api/dead-letters/dead-2/replay");
        assertThat(accepted.statusCode()).isEqualTo(200);
        assertThat(accepted.body()).contains("\"deadId\":\"dead-2\"")
                .contains("\"accepted\":true")
                .contains("\"notBefore\":");
        assertThat(failureStore.findDead("dead-2")).isEmpty();

        HttpResponse<String> rejected = post("/api/dead-letters/missing/replay");
        assertThat(rejected.statusCode()).isEqualTo(404);
        assertThat(rejected.body()).contains("\"accepted\":false").contains("unknown dead letter");
    }

    @Test
    void replayHonoursExplicitNotBefore() throws Exception {
        addDeadLetter("dead-3");
        String when = "2031-02-03T04:05:06Z";
        HttpResponse<String> response = post("/api/dead-letters/dead-3/replay?notBefore=" + when);
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.body()).contains(when);
        assertThat(horae.handle(ScheduleId.of("dashboard-schedule")).info().nextFireAt())
                .isEqualTo(Instant.parse(when));
    }

    @Test
    void htmlPageIsSelfContained() throws Exception {
        HttpResponse<String> response = get("/");
        assertThat(response.statusCode()).isEqualTo(200);
        assertThat(response.headers().firstValue("Content-Type")).hasValueSatisfying(
                value -> assertThat(value).startsWith("text/html"));
        assertThat(response.body()).contains("<!doctype html>")
                .contains("Schedules")
                .contains("Dead letters")
                .contains("/api/dead-letters/")
                .doesNotContain("<script src=");
    }

    @Test
    void unknownPathAndWrongMethodAreRejected() throws Exception {
        assertThat(get("/nope").statusCode()).isEqualTo(404);
        HttpResponse<String> wrongMethod = client.send(
                HttpRequest.newBuilder(URI.create(base + "/api/schedules")).POST(HttpRequest.BodyPublishers.noBody()).build(),
                HttpResponse.BodyHandlers.ofString());
        assertThat(wrongMethod.statusCode()).isEqualTo(405);
        assertThat(wrongMethod.headers().firstValue("Allow")).hasValue("GET");
    }

    @Test
    void stopIsIdempotentAndPortIsSelectable() {
        assertThat(dashboard.isRunning()).isTrue();
        dashboard.stop();
        assertThat(dashboard.isRunning()).isFalse();
        dashboard.stop();
        dashboard.start();
        assertThat(dashboard.isRunning()).isTrue();
        assertThat(dashboard.port()).isGreaterThan(0);
    }
}
