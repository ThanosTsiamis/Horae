package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.OverlapPolicy;
import io.github.thanostsiamis.horae.api.RetryPolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.JobSpec;
import io.github.thanostsiamis.horae.api.control.ScheduleSpec;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcDefinitionStoreTest {

    private JdbcDataSource source() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:horae-def-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        return ds;
    }

    private static StoredSchedule definition(String tenant) {
        JobSpec job = new JobSpec(
                JobId.tenant("payments", "settle", tenant), "settle-handler",
                io.github.thanostsiamis.horae.api.JobData.of("region", "eu"),
                RetryPolicy.exponentialWithJitter(Duration.ofSeconds(1), Duration.ofMinutes(5), 5),
                Duration.ofSeconds(30), 4, OverlapPolicy.FORBID, 3, 7, List.of("holidays"));
        ScheduleSpec schedule = ScheduleSpec.cron(ScheduleId.of(tenant + "-nightly"),
                "0 0 3 * * ?", "Europe/Athens", MisfirePolicy.SKIP);
        return new StoredSchedule(job, schedule, true);
    }

    @Test
    void definitionsRoundTripAndAreSharedAcrossNodes() {
        JdbcDataSource ds = source();
        JdbcDefinitionStore nodeA = new JdbcDefinitionStore(ds);
        JdbcDefinitionStore nodeB = new JdbcDefinitionStore(ds);
        nodeA.initializeSchema();

        nodeA.save(definition("acme"));
        assertThat(nodeB.find(ScheduleId.of("acme-nightly"))).isPresent();
        StoredSchedule loaded = nodeB.find(ScheduleId.of("acme-nightly")).orElseThrow();
        assertThat(loaded.job().handler()).isEqualTo("settle-handler");
        assertThat(loaded.job().data().get("region")).isEqualTo("eu");
        assertThat(loaded.job().retryPolicy().jitter()).isTrue();
        assertThat(loaded.job().retryPolicy().maxAttempts()).isEqualTo(5);
        assertThat(loaded.job().calendarNames()).containsExactly("holidays");
        assertThat(loaded.job().shards()).isEqualTo(3);
        assertThat(loaded.schedule().expression()).isEqualTo("0 0 3 * * ?");
        assertThat(loaded.schedule().zone()).isEqualTo("Europe/Athens");
        assertThat(nodeB.list("acme")).hasSize(1);
        assertThat(nodeB.list("other")).isEmpty();

        nodeB.remove(ScheduleId.of("acme-nightly"));
        assertThat(nodeA.list()).isEmpty();
    }
}
