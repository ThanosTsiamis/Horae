package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.failure.AttemptRecord;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.ExecutionResult;
import io.github.thanostsiamis.horae.api.spi.Registration;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Lease renewal and retention primitives that the basic store tests never exercise. */
class JdbcLeaseAndRetentionTest {

    private DataSource dataSource;

    @BeforeEach
    void setUp() {
        JdbcDataSource source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:horae-retention-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        source.setUser("sa");
        dataSource = source;
        new JdbcJobStore(dataSource, JdbcDialect.H2).initializeSchema();
        new JdbcFailureStore(dataSource).initializeSchema();
    }

    private static Registration registration(ScheduleId id, Instant fireAt) {
        return new Registration(JobDefinition.named("lease-test").running(context -> {}).build(),
                Once.at(id, fireAt), MisfirePolicy.FIRE_ONCE_NOW, fireAt);
    }

    @Test
    void heartbeatExtendsLeaseSoExpiredRecoveryCannotStealTheClaim() {
        JdbcJobStore store = new JdbcJobStore(dataSource, JdbcDialect.H2);
        Instant now = Instant.now();
        ScheduleId id = ScheduleId.of("lease-1");
        store.register(registration(id, now.minusSeconds(1)));

        List<Claim> claimed = store.claimDue(now, Duration.ofSeconds(10), 10);
        assertThat(claimed).hasSize(1);
        store.heartbeat(claimed, now.plusSeconds(60));

        // Without the heartbeat this window would be recoverable; after it, the lease is still live.
        assertThat(store.recoverExpired(now.plusSeconds(20), Duration.ofSeconds(10), 10)).isEmpty();
        assertThat(store.claimDue(now.plusSeconds(20), Duration.ofSeconds(10), 10)).isEmpty();
    }

    @Test
    void fireIdIsPersistedAcrossRecoveryAndClearedOnCompletion() {
        JdbcJobStore store = new JdbcJobStore(dataSource, JdbcDialect.H2);
        Instant now = Instant.now();
        ScheduleId id = ScheduleId.of("fire-id-jdbc");
        store.register(registration(id, now.minusSeconds(1)));

        Claim first = store.claimDue(now, Duration.ofSeconds(10), 1).getFirst();
        store.release(first);
        Claim second = store.claimDue(now, Duration.ofSeconds(10), 1).getFirst();
        assertThat(second.fireId()).isEqualTo(first.fireId());
        assertThat(second.executionId()).isNotEqualTo(first.executionId());

        store.complete(second, ExecutionResult.success(), now.plusSeconds(60));
        Claim third = store.claimDue(now.plusSeconds(61), Duration.ofSeconds(10), 1).getFirst();
        assertThat(third.fireId()).isNotEqualTo(first.fireId());
    }

    @Test
    void attemptHistoryCanBePurgedAndReset() {
        JdbcFailureStore failures = new JdbcFailureStore(dataSource);
        Instant ended = Instant.now();
        ScheduleId schedule = ScheduleId.of("history-1");
        failures.record(new AttemptRecord("exec-1", JobId.of("job"), schedule, "key", 1,
                ended.minusMillis(5), ended, true, null));

        assertThat(failures.purgeHistoryBefore(ended.plusSeconds(1), 10)).isEqualTo(1);
        assertThat(failures.purgeHistoryBefore(ended.plusSeconds(1), 10)).isZero();

        failures.record(new AttemptRecord("exec-2", JobId.of("job"), schedule, "key", 1,
                ended, ended, false, "boom"));
        failures.resetHistory(schedule);
        assertThat(failures.purgeHistoryBefore(ended.plusSeconds(1), 10)).isZero();
    }

    @Test
    void deadLetterCanBeFoundAndRemoved() {
        JdbcFailureStore failures = new JdbcFailureStore(dataSource);
        Instant now = Instant.now();
        failures.deadLetter(new DeadLetterEntry("dead-1", JobId.of("job"), ScheduleId.of("dead-1"),
                "key", "boom", 3, "FATAL", now, now.plusSeconds(60)));

        assertThat(failures.findDead("dead-1")).isPresent();
        failures.removeDead("dead-1");
        assertThat(failures.findDead("dead-1")).isEmpty();
        assertThat(failures.deadCount()).isZero();
    }
}
