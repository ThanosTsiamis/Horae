package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.TraceContext;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.RbacPolicy;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.core.DeclarativeScheduler;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import io.github.thanostsiamis.horae.core.DefaultManagementApi;
import io.github.thanostsiamis.horae.core.InMemoryAuditStore;
import io.github.thanostsiamis.horae.core.InMemoryDefinitionStore;
import io.github.thanostsiamis.horae.core.InMemoryFailureStore;
import io.github.thanostsiamis.horae.core.InMemoryJobHandlerRegistry;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;

class OpsDashboardSecurityTest {

    @Test
    void literalNullTokenDoesNotAuthenticate() {
        io.github.thanostsiamis.horae.api.Horae scheduler =
                io.github.thanostsiamis.horae.core.DefaultHorae.builder().build();
        OpsDashboard locked = new OpsDashboard(new DefaultOpsService(scheduler,
                new InMemoryFailureStore(), null, null, Clock.systemUTC()), "127.0.0.1", 0, "null");
        locked.start();
        try {
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + locked.port() + "/health"))
                            .GET().build(), HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(401);
        } catch (Exception e) {
            throw new RuntimeException(e);
        } finally {
            locked.close();
        }
    }

    @Test
    void replayIsAuditedAndCrossOriginPostIsRejected() throws Exception {
        InMemoryFailureStore failures = new InMemoryFailureStore();
        Horae horae = DefaultHorae.builder().failureStore(failures).build();
        horae.schedule(JobDefinition.named("j").running(c -> {}).build(),
                Once.at(ScheduleId.of("s1"), Instant.now().plusSeconds(60)), MisfirePolicy.SKIP);
        failures.deadLetter(new DeadLetterEntry("d1", JobId.of("j"), ScheduleId.of("s1"),
                "key", "boom", 2, "MAX_ATTEMPTS", Instant.now(), Instant.now().plusSeconds(60),
                TraceContext.NONE.traceId()));

        InMemoryAuditStore audit = new InMemoryAuditStore();
        DefaultManagementApi api = new DefaultManagementApi(horae, new InMemoryDefinitionStore(),
                new DeclarativeScheduler(horae, new InMemoryDefinitionStore(), new InMemoryJobHandlerRegistry()),
                failures, audit, RbacPolicy.defaultPolicy(), Clock.systemUTC());
        OpsDashboard dashboard = new OpsDashboard(new DefaultOpsService(horae, failures, api, Actor.system(), Clock.systemUTC()),
                "127.0.0.1", 0, null, token -> Actor.system());
        dashboard.start();
        try {
            String base = "http://127.0.0.1:" + dashboard.port();
            HttpClient client = HttpClient.newHttpClient();
            HttpResponse<String> csrf = client.send(HttpRequest.newBuilder(
                            URI.create(base + "/api/dead-letters/d1/replay"))
                            .header("Origin", "https://evil.example")
                            .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(csrf.statusCode()).isEqualTo(403);

            HttpResponse<String> ok = client.send(HttpRequest.newBuilder(
                            URI.create(base + "/api/dead-letters/d1/replay"))
                            .POST(HttpRequest.BodyPublishers.noBody()).build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(ok.statusCode()).isEqualTo(200);
            assertThat(audit.list(null, null, 10)).anyMatch(event -> event.action().equals("replay")
                    && event.allowed());
        } finally {
            dashboard.close();
            horae.close();
        }
    }
}
