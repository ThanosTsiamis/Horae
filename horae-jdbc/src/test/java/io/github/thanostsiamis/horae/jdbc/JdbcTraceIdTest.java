package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcTraceIdTest {

    @Test
    void deadLetterTraceIdSurvivesRoundTrip() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:horae-trace-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        JdbcFailureStore store = new JdbcFailureStore(ds);
        store.initializeSchema();
        store.deadLetter(new DeadLetterEntry("d1", JobId.of("j"), ScheduleId.of("s"),
                "key", "boom", 2, "MAX_ATTEMPTS", Instant.now(), null, "trace-abc"));

        assertThat(store.findDead("d1").orElseThrow().traceId()).isEqualTo("trace-abc");
    }
}
