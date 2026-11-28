package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.Registration;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.io.PrintWriter;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcLeakAndPriorityTest {

    private static JdbcDataSource h2() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:horae-leak-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        return ds;
    }

    @Test
    void claimAndHeartbeatCloseEveryConnection() {
        JdbcDataSource real = h2();
        AtomicInteger opened = new AtomicInteger();
        AtomicInteger closed = new AtomicInteger();
        DataSource counting = (DataSource) Proxy.newProxyInstance(
                DataSource.class.getClassLoader(), new Class<?>[]{DataSource.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("getConnection")) {
                        Connection connection = (Connection) method.invoke(real, args);
                        opened.incrementAndGet();
                        return Proxy.newProxyInstance(Connection.class.getClassLoader(),
                                new Class<?>[]{Connection.class}, (cp, cm, ca) -> {
                                    if (cm.getName().equals("close")) {
                                        closed.incrementAndGet();
                                    }
                                    try {
                                        return cm.invoke(connection, ca);
                                    } catch (java.lang.reflect.InvocationTargetException e) {
                                        throw e.getCause();
                                    }
                                });
                    }
                    try {
                        return method.invoke(real, args);
                    } catch (java.lang.reflect.InvocationTargetException e) {
                        throw e.getCause();
                    }
                });

        JdbcJobStore store = new JdbcJobStore(counting, JdbcDialect.H2);
        store.initializeSchema();
        int afterSchema = opened.get();
        assertThat(closed.get()).isEqualTo(afterSchema);

        Instant fireAt = Instant.now().minusSeconds(1);
        store.register(new Registration(JobDefinition.named("p").running(c -> {}).build(),
                Once.at(ScheduleId.of("leak-1"), fireAt), MisfirePolicy.SKIP, fireAt));
        for (int i = 0; i < 5; i++) {
            store.claimDue(Instant.now(), Duration.ofMillis(10), 10);
        }
        List<Claim> claims = store.claimDue(Instant.now(), Duration.ofSeconds(30), 10);
        store.heartbeat(claims, Instant.now().plusSeconds(30));

        assertThat(opened.get()).isEqualTo(closed.get());
    }

    @Test
    void jdbcClaimsHighestPriorityFirst() {
        JdbcJobStore store = new JdbcJobStore(h2(), JdbcDialect.H2);
        store.initializeSchema();
        Instant fireAt = Instant.now().minusSeconds(1);
        store.register(registration("low", fireAt, 1));
        store.register(registration("high", fireAt, 9));

        List<Claim> claims = store.claimDue(Instant.now(), Duration.ofSeconds(30), 1);
        assertThat(claims).hasSize(1);
        assertThat(claims.get(0).scheduleId().value()).isEqualTo("high");
    }

    @Test
    void skipAllRearmsShardedClaim() {
        JdbcJobStore store = new JdbcJobStore(h2(), JdbcDialect.H2);
        store.initializeSchema();
        Instant fireAt = Instant.now().minusSeconds(1);
        JobDefinition job = JobDefinition.named("sharded").running(c -> {}).shards(3).build();
        store.register(new Registration(job, Once.at(ScheduleId.of("skip-all"), fireAt),
                MisfirePolicy.SKIP, fireAt));
        Claim claim = store.claimDue(Instant.now(), Duration.ofSeconds(30), 10).get(0);
        Instant next = Instant.now().plusSeconds(60);

        store.skipAll(claim, next);

        assertThat(store.state(claim.scheduleId()).owner()).isNull();
        assertThat(store.state(claim.scheduleId()).nextFireAt().toEpochMilli()).isEqualTo(next.toEpochMilli());
    }

    private static Registration registration(String id, Instant fireAt, int priority) {
        JobDefinition job = JobDefinition.named("j").running(c -> {}).priority(priority).build();
        return new Registration(job, Once.at(ScheduleId.of(id), fireAt), MisfirePolicy.SKIP, fireAt);
    }
}
