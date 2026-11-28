package io.github.thanostsiamis.horae.ops.config;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.Job;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.RetryPolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import io.github.thanostsiamis.horae.cron.Cron;
import org.junit.jupiter.api.Test;

import java.net.URISyntaxException;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ScheduleConfigLoaderTest {

    private static Map<String, Job> noOpJobs(String... names) {
        Map<String, Job> jobs = new java.util.LinkedHashMap<>();
        for (String name : names) {
            jobs.put(name, context -> { });
        }
        return jobs;
    }

    private static Path sample() throws URISyntaxException {
        return Path.of(ScheduleConfigLoaderTest.class.getResource("/horae-schedules.sample.json").toURI());
    }

    @Test
    void loadsSampleConfigIntoHorae() throws Exception {
        Horae horae = DefaultHorae.builder().build();
        try {
            List<ScheduleId> ids = new ScheduleConfigLoader(noOpJobs("healthCheck", "nightlyReport", "warmup"))
                    .load(horae, sample());
            assertThat(ids).extracting(ScheduleId::value)
                    .containsExactly("acme/ops-health-check", "ops-nightly-report", "ops-warmup");
            List<ScheduleSnapshot> snapshots = horae.list(new io.github.thanostsiamis.horae.api.PageRequest(1000, 0)).items();
            assertThat(snapshots).hasSize(3);
            assertThat(snapshots).extracting(ScheduleSnapshot::id).containsAll(ids);
            ScheduleSnapshot health = snapshots.stream()
                    .filter(snapshot -> snapshot.id().equals(ids.get(0)))
                    .findFirst().orElseThrow();
            assertThat(health.jobId().group()).isEqualTo("ops");
            assertThat(health.tenant()).isEqualTo("acme");
            assertThat(health.nextFireAt()).isAfter(Instant.now());
        } finally {
            horae.close();
        }
    }

    @Test
    void parsesFixedRateRetryDataAndMisfirePolicy() {
        String json = """
                {"schedules":[{
                  "id":"fixed-1", "name":"healthCheck", "type":"fixedRate",
                  "period":"PT1H", "initialDelay":"PT10S", "misfirePolicy":"SKIP",
                  "retry":{"kind":"EXPONENTIAL","baseDelay":"PT2S","maxDelay":"PT1M","maxAttempts":4,"jitter":true},
                  "timeout":"PT30S", "data":{"url":"https://example.test","retries":"3"},
                  "maxConcurrency":2, "overlapPolicy":"ALLOW", "shards":3, "priority":9
                }]}
                """;
        ScheduleDefinition definition = new ScheduleConfigLoader(noOpJobs("healthCheck")).parse(json).get(0);

        assertThat(definition.id().value()).isEqualTo("fixed-1");
        assertThat(definition.schedule()).isInstanceOf(FixedRate.class);
        FixedRate fixed = (FixedRate) definition.schedule();
        assertThat(fixed.period()).isEqualTo(Duration.ofHours(1));
        assertThat(fixed.initialDelay()).isEqualTo(Duration.ofSeconds(10));
        assertThat(definition.misfirePolicy()).isEqualTo(MisfirePolicy.SKIP);
        assertThat(definition.retryPolicy().kind()).isEqualTo(RetryPolicy.Kind.EXPONENTIAL);
        assertThat(definition.retryPolicy().maxAttempts()).isEqualTo(4);
        assertThat(definition.retryPolicy().jitter()).isTrue();
        assertThat(definition.timeout()).isEqualTo(Duration.ofSeconds(30));
        assertThat(definition.data().values()).containsEntry("url", "https://example.test").containsEntry("retries", "3");
        assertThat(definition.maxConcurrency()).isEqualTo(2);
        assertThat(definition.overlapPolicy().name()).isEqualTo("ALLOW");
        assertThat(definition.shards()).isEqualTo(3);
        assertThat(definition.priority()).isEqualTo(9);
    }

    @Test
    void parsesCronAndOnceSchedules() {
        String json = """
                [{"id":"cron-1","name":"nightly","type":"cron","expression":"0 0 2 * * ?","zone":"Europe/Athens"},
                 {"id":"once-1","name":"warmup","type":"once","at":"2030-01-01T00:00:00Z"}]
                """;
        List<ScheduleDefinition> definitions = new ScheduleConfigLoader(noOpJobs()).parse(json);
        assertThat(definitions).hasSize(2);
        Cron cron = (Cron) definitions.get(0).schedule();
        assertThat(cron.expressionText()).isEqualTo("0 0 2 * * ?");
        assertThat(cron.zone().getId()).isEqualTo("Europe/Athens");
        assertThat(definitions.get(0).misfirePolicy()).isEqualTo(MisfirePolicy.FIRE_ONCE_NOW);
        Once once = (Once) definitions.get(1).schedule();
        assertThat(once.fireAt()).isEqualTo(Instant.parse("2030-01-01T00:00:00Z"));
    }

    @Test
    void rejectsUnknownJobAtRegistration() {
        Horae horae = DefaultHorae.builder().build();
        try {
            assertThatThrownBy(() -> new ScheduleConfigLoader(noOpJobs("other")).load(horae, sample()))
                    .isInstanceOf(HoraeException.class)
                    .hasMessageContaining("unknown job in schedule config: healthCheck");
            assertThat(horae.list(new io.github.thanostsiamis.horae.api.PageRequest(1000, 0)).items()).isEmpty();
        } finally {
            horae.close();
        }
    }

    @Test
    void rejectsInvalidScheduleTypeAndMissingFields() {
        ScheduleConfigLoader loader = new ScheduleConfigLoader(noOpJobs());
        assertThatThrownBy(() -> loader.parse("{\"schedules\":[{\"id\":\"a\",\"name\":\"b\",\"type\":\"hourly\"}]}"))
                .isInstanceOf(HoraeException.class)
                .hasMessageContaining("unknown type 'hourly'");
        assertThatThrownBy(() -> loader.parse("{\"schedules\":[{\"name\":\"b\",\"type\":\"once\",\"at\":\"2030-01-01T00:00:00Z\"}]}"))
                .isInstanceOf(HoraeException.class)
                .hasMessageContaining("requires a non-empty 'id'");
    }

    @Test
    void resolverFunctionCanBeUsedInsteadOfAMap() {
        String json = """
                {"schedules":[{"id":"s","job":"computed","type":"once","at":"2030-01-01T00:00:00Z"}]}
                """;
        Horae horae = DefaultHorae.builder().build();
        try {
            ScheduleConfigLoader loader = new ScheduleConfigLoader(name -> {
                assertThat(name).isEqualTo("computed");
                return context -> { };
            });
            assertThat(loader.load(horae, json)).extracting(ScheduleId::value).containsExactly("s");
            assertThat(horae.list(new io.github.thanostsiamis.horae.api.PageRequest(1000, 0)).items()).hasSize(1);
            var loaded = horae.list(new io.github.thanostsiamis.horae.api.PageRequest(1000, 0)).items();
            assertThat(loaded.get(0).jobId().name()).isEqualTo("computed");
        } finally {
            horae.close();
        }
    }
}
