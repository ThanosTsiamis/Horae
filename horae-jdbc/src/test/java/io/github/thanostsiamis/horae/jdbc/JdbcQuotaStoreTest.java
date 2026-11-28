package io.github.thanostsiamis.horae.jdbc;

import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcQuotaStoreTest {

    @Test
    void quotaIsSharedAcrossNodes() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:horae-quota-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        JdbcQuotaStore nodeA = new JdbcQuotaStore(ds);
        JdbcQuotaStore nodeB = new JdbcQuotaStore(ds);
        nodeA.initializeSchema();
        Instant window = Instant.parse("2026-01-01T10:00:00Z");

        assertThat(nodeA.tryAcquire("acme", window, Duration.ofMinutes(1), 2).allowed()).isTrue();
        assertThat(nodeB.tryAcquire("acme", window, Duration.ofMinutes(1), 2).allowed()).isTrue();
        assertThat(nodeA.tryAcquire("acme", window, Duration.ofMinutes(1), 2).allowed()).isFalse();
        assertThat(nodeB.used("acme", window)).isEqualTo(2);
    }
}
