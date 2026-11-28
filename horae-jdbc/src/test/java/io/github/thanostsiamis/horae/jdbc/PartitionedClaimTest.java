package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.Registration;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class PartitionedClaimTest {

    @Test
    void eachPartitionClaimsOnlyItsOwnBucket() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:horae-part-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        JdbcJobStore store = new JdbcJobStore(ds, JdbcDialect.H2, 8);
        store.initializeSchema();
        Instant fireAt = Instant.now().minusSeconds(1);

        Set<String> expected = new HashSet<>();
        for (int i = 0; i < 64; i++) {
            String id = "partition-" + i;
            expected.add(id);
            JobDefinition job = JobDefinition.named("p").running(context -> {}).build();
            store.register(new Registration(job, Once.at(ScheduleId.of(id), fireAt),
                    MisfirePolicy.SKIP, fireAt));
        }

        Set<String> claimed = new HashSet<>();
        for (int partition = 0; partition < 8; partition++) {
            for (Claim claim : store.claimDue(Instant.now(), Duration.ofSeconds(10), 100, partition)) {
                claimed.add(claim.scheduleId().value());
                assertThat(Math.floorMod(claim.scheduleId().value().hashCode(), 8)).isEqualTo(partition);
            }
        }
        assertThat(claimed).isEqualTo(expected);
    }
}
