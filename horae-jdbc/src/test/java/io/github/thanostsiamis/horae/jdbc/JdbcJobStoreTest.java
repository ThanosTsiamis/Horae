package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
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

class JdbcJobStoreTest {

    private DataSource dataSource;

    @BeforeEach
    void setUp() {
        JdbcDataSource source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:horae-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        source.setUser("sa");
        source.setPassword("");
        dataSource = source;
        new JdbcJobStore(dataSource, JdbcDialect.H2).initializeSchema();
    }

    private Registration registration(ScheduleId id, Instant fireAt) {
        JobDefinition job = JobDefinition.named("jdbc-test")
                .running(context -> {})
                .withData(JobData.of("key", "value"))
                .build();
        return new Registration(job, Once.at(id, fireAt), MisfirePolicy.FIRE_ONCE_NOW, fireAt);
    }

    @Test
    void claimsAndCompletesWork() {
        JdbcJobStore store = new JdbcJobStore(dataSource, JdbcDialect.H2);
        Instant fireAt = Instant.now().minusSeconds(1);
        ScheduleId id = ScheduleId.of("jdbc-1");
        store.register(registration(id, fireAt));

        List<Claim> claims = store.claimDue(Instant.now(), Duration.ofSeconds(10), 10);
        assertThat(claims).hasSize(1);
        Claim claim = claims.get(0);
        assertThat(claim.scheduleId()).isEqualTo(id);
        assertThat(claim.owner()).isEqualTo(store.instanceId());
        assertThat(claim.jobId().name()).isEqualTo("jdbc-test");

        assertThat(store.claimDue(Instant.now(), Duration.ofSeconds(10), 10)).isEmpty();

        store.complete(claim, ExecutionResult.success(), Instant.now().plusSeconds(60));
        assertThat(store.state(id).successfulRuns()).isEqualTo(1);
        assertThat(store.state(id).nextFireAt()).isAfter(Instant.now());
    }

    @Test
    void twoNodesNeverClaimTheSameScheduleTwice() {
        JdbcJobStore nodeA = new JdbcJobStore(dataSource, JdbcDialect.H2);
        JdbcJobStore nodeB = new JdbcJobStore(dataSource, JdbcDialect.H2);
        Instant fireAt = Instant.now().minusSeconds(1);
        nodeA.register(registration(ScheduleId.of("jdbc-2"), fireAt));
        nodeB.registerIfAbsent(registration(ScheduleId.of("jdbc-2"), fireAt));

        List<Claim> a = nodeA.claimDue(Instant.now(), Duration.ofSeconds(10), 10);
        List<Claim> b = nodeB.claimDue(Instant.now(), Duration.ofSeconds(10), 10);

        assertThat(a).hasSize(1);
        assertThat(b).isEmpty();
    }

    @Test
    void pauseResumeAndTriggerNow() {
        JdbcJobStore store = new JdbcJobStore(dataSource, JdbcDialect.H2);
        ScheduleId id = ScheduleId.of("jdbc-3");
        store.register(registration(id, Instant.now().minusSeconds(1)));

        store.pause(id);
        assertThat(store.claimDue(Instant.now(), Duration.ofSeconds(10), 10)).isEmpty();

        store.resume(id);
        assertThat(store.claimDue(Instant.now(), Duration.ofSeconds(10), 10)).hasSize(1);

        store.triggerNow(id, Instant.now());
        assertThat(store.state(id).nextFireAt()).isAfter(Instant.now().minusSeconds(2));
    }

    @Test
    void recoversExpiredLeases() throws InterruptedException {
        JdbcJobStore store = new JdbcJobStore(dataSource, JdbcDialect.H2);
        ScheduleId id = ScheduleId.of("jdbc-4");
        store.register(registration(id, Instant.now().minusSeconds(10)));

        store.claimDue(Instant.now(), Duration.ofMillis(1), 10);
        Thread.sleep(5);
        List<Claim> recovered = store.recoverExpired(Instant.now(), Duration.ofSeconds(10), 10);

        assertThat(recovered).hasSize(1);
        assertThat(recovered.get(0).scheduleId()).isEqualTo(id);
    }
}
