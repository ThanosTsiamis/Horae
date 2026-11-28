package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import javax.sql.DataSource;
import java.time.Duration;
import java.time.Instant;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class ShardedJdbcFailureTest {

    @Test
    void shardedJobDoesNotWedgeWithJdbcFailureStore() throws Exception {
        JdbcDataSource source = new JdbcDataSource();
        source.setURL("jdbc:h2:mem:horae-shards-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        source.setUser("sa");
        DataSource ds = source;
        JdbcJobStore store = new JdbcJobStore(ds, JdbcDialect.H2);
        store.initializeSchema();
        JdbcFailureStore failures = new JdbcFailureStore(ds);
        failures.initializeSchema();

        DefaultHorae horae = DefaultHorae.builder()
                .store(store).failureStore(failures)
                .tickInterval(Duration.ofMillis(10))
                .build();
        try {
            horae.start();
            CountDownLatch done = new CountDownLatch(2);
            JobDefinition job = JobDefinition.named("sharded")
                    .running(context -> done.countDown())
                    .shards(2)
                    .build();
            ScheduleId id = horae.schedule(job,
                    Once.at(ScheduleId.of("sharded-jdbc"), Instant.now().minusSeconds(1)),
                    MisfirePolicy.FIRE_ONCE_NOW);

            assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (store.state(id).owner() != null && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertThat(store.state(id).owner()).isNull();
            assertThat(store.state(id).successfulRuns()).isEqualTo(1);
        } finally {
            horae.close();
        }
    }
}
