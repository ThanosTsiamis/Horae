package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.spi.OutboxRecord;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.sql.Connection;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcOutboxStoreTest {

    private DataSource dataSource;
    private JdbcOutboxStore store;

    @BeforeEach
    void setUp() {
        JdbcDataSource source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:outbox-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        source.setUser("sa");
        source.setPassword("");
        dataSource = source;
        store = new JdbcOutboxStore(dataSource);
        store.initializeSchema();
    }

    @Test
    void appendCanParticipateInCallerTransaction() throws Exception {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            store.append(connection, OutboxFixtures.record(" rolled-back ", 1));
            connection.rollback();
        }
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            store.append(connection, OutboxFixtures.record("committed", 2));
            connection.commit();
        }
        assertThat(store.find(" rolled-back ")).isEmpty();
        assertThat(store.find("committed")).isPresent();
        assertThat(store.size()).isEqualTo(1);
    }

    @Test
    void headersAndPayloadRoundTrip() {
        store.append(OutboxFixtures.record("a", 0));
        OutboxRecord loaded = store.find("a").orElseThrow();
        assertThat(loaded.topic()).isEqualTo("topic-a");
        assertThat(loaded.payload()).isEqualTo("payload-a");
        assertThat(loaded.headers()).containsEntry("trace", "t-a");
        assertThat(loaded.createdAt()).isEqualTo(Instant.parse("2026-01-01T00:00:00Z"));
    }

    @Test
    void pendingIsBoundedAndOrdered() {
        store.append(OutboxFixtures.record("c", 3));
        store.append(OutboxFixtures.record("a", 1));
        store.append(OutboxFixtures.record("b", 2));
        assertThat(store.pending(2)).extracting(OutboxRecord::id).containsExactly("a", "b");
        store.markPublished("a", Instant.parse("2026-01-02T00:00:00Z"));
        assertThat(store.pending(10)).extracting(OutboxRecord::id).containsExactly("b", "c");
        assertThat(store.find("a").orElseThrow().publishedAt()).isEqualTo(Instant.parse("2026-01-02T00:00:00Z"));
        assertThat(store.publishedCount()).isEqualTo(1);
    }

    @Test
    void twoNodesCannotClaimTheSameRecord() {
        JdbcOutboxStore other = new JdbcOutboxStore(dataSource);
        for (int i = 0; i < 3; i++) {
            store.append(OutboxFixtures.record("r" + i, i));
        }
        Instant now = Instant.now();
        List<OutboxRecord> first = store.claim(2, "node-a", Duration.ofMinutes(1), now);
        List<OutboxRecord> second = other.claim(2, "node-b", Duration.ofMinutes(1), now);

        assertThat(first).extracting(OutboxRecord::id).containsExactly("r0", "r1");
        assertThat(second).extracting(OutboxRecord::id).containsExactly("r2");
        assertThat(other.claim(2, "node-b", Duration.ofMinutes(1), now)).isEmpty();

        String claimedByA = first.get(0).id();
        assertThat(other.markPublished(claimedByA, "node-b", Instant.now())).isFalse();
        assertThat(store.markPublished(claimedByA, "node-a", Instant.now())).isTrue();
        assertThat(store.find(claimedByA).orElseThrow().publishedAt()).isNotNull();
    }

    @Test
    void expiredLeaseIsReclaimable() {
        store.append(OutboxFixtures.record("a", 1));
        Instant now = Instant.now();
        assertThat(store.claim(1, "node-a", Duration.ofMillis(5), now)).hasSize(1);
        assertThat(store.claim(1, "node-b", Duration.ofMinutes(1), now.plusSeconds(1)))
                .extracting(OutboxRecord::id).containsExactly("a");
    }

    @Test
    void plainMarkPublishedDoesNotRequireALease() {
        store.append(OutboxFixtures.record("a", 1));
        store.markPublished("a", Instant.parse("2026-01-02T00:00:00Z"));
        assertThat(store.pending(10)).isEmpty();
        assertThat(store.publishedCount()).isEqualTo(1);
    }
}
