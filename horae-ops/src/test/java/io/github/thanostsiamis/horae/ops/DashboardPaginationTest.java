package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import io.github.thanostsiamis.horae.core.InMemoryFailureStore;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class DashboardPaginationTest {

    @Test
    void schedulesEndpointHonoursLimitAndOffset() throws Exception {
        Horae horae = DefaultHorae.builder().build();
        FailureStore failures = new InMemoryFailureStore();
        Instant fire = Instant.now().plusSeconds(60);
        for (int i = 0; i < 6; i++) {
            horae.schedule(JobDefinition.named("j").running(c -> {}).build(),
                    Once.at(ScheduleId.of("paged-" + i), fire), MisfirePolicy.SKIP);
        }
        OpsDashboard dashboard = new OpsDashboard(
                new DefaultOpsService(horae, failures, null, null, java.time.Clock.systemUTC()),
                "127.0.0.1", 0, null);
        dashboard.start();
        try {
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + dashboard.port()
                            + "/api/schedules?limit=2&offset=2")).GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            long shown = response.body().split("paged-", -1).length - 1L;
            assertThat(shown).isEqualTo(2);
            assertThat(response.headers().firstValue("X-Total-Count")).contains("6");
        } finally {
            dashboard.close();
            horae.close();
        }
    }
}
