package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.spi.Registration;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** The Flyway baseline must be usable without the runtime CREATE TABLE IF NOT EXISTS path. */
class FlywayMigrationTest {

    @Test
    void baselineSchemaSupportsTheStoreProtocol() throws Exception {
        JdbcDataSource source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:horae-flyway-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        source.setUser("sa");

        for (String migration : new String[]{"V1__horae_schema.sql", "V2__add_fire_id.sql"}) {
            try (InputStream in = getClass().getResourceAsStream("/db/migration/" + migration)) {
                assertThat(in).as(migration).isNotNull();
                String sql = new String(in.readAllBytes(), StandardCharsets.UTF_8);
                String[] statements = sql.split(";");
                try (Connection connection = source.getConnection(); Statement statement = connection.createStatement()) {
                    for (String part : statements) {
                        String cleaned = part.lines()
                                .filter(line -> !line.strip().startsWith("--"))
                                .reduce("", (a, b) -> a + b + "\n")
                                .strip();
                        if (!cleaned.isEmpty()) {
                            statement.execute(cleaned);
                        }
                    }
                }
            }
        }

        try (Connection connection = source.getConnection(); Statement statement = connection.createStatement()) {
            for (String table : new String[]{"horae_schedule", "horae_attempt_history", "horae_dead_letter",
                    "horae_calendar", "horae_definition", "horae_quota", "horae_audit", "horae_outbox"}) {
                statement.execute("SELECT COUNT(*) FROM " + table);
            }
        }

        JdbcJobStore store = new JdbcJobStore(source, JdbcDialect.H2);
        // The runtime DDL must be a no-op on a migrated database (schema parity smoke test).
        store.initializeSchema();
        Instant fireAt = Instant.now().minusSeconds(1);
        ScheduleId id = ScheduleId.of("flyway-1");
        store.register(new Registration(JobDefinition.named("flyway").running(context -> {}).build(),
                Once.at(id, fireAt), MisfirePolicy.FIRE_ONCE_NOW, fireAt));
        assertThat(store.claimDue(Instant.now(), Duration.ofSeconds(30), 1)).hasSize(1);
    }
}
