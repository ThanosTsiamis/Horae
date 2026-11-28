package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.PageRequest;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import io.github.thanostsiamis.horae.core.InMemoryFailureStore;
import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.time.Clock;

import static org.assertj.core.api.Assertions.assertThat;

/** The dashboard can be constructed with only a service: no store leaks into the controller. */
class OpsServiceLayeringTest {

    @Test
    void dashboardWorksWithServiceOnly() throws Exception {
        Horae horae = DefaultHorae.builder().build();
        FailureStore failures = new InMemoryFailureStore();
        horae.start();
        OpsService service = new DefaultOpsService(horae, failures, null, null, Clock.systemUTC());
        assertThat(service.schedules(PageRequest.DEFAULT).items()).isEmpty();
        assertThat(service.deadLetters(PageRequest.DEFAULT).items()).isEmpty();
        assertThat(service.health().state()).isEqualTo("STARTED");

        OpsDashboard dashboard = new OpsDashboard(service, "127.0.0.1", 0, null);
        dashboard.start();
        try {
            HttpResponse<String> response = HttpClient.newHttpClient().send(
                    HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + dashboard.port() + "/health"))
                            .GET().build(),
                    HttpResponse.BodyHandlers.ofString());
            assertThat(response.statusCode()).isEqualTo(200);
            assertThat(response.body()).contains("UP");
        } finally {
            dashboard.close();
            horae.close();
        }
    }
}
