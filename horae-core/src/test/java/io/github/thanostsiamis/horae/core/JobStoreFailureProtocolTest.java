package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.ExecutionResult;
import io.github.thanostsiamis.horae.api.spi.Registration;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/** Regression tests for lease fencing, shard aggregation and attempt accounting. */
class JobStoreFailureProtocolTest {

    private static Registration registration(int shards, Instant fireAt) {
        JobDefinition job = JobDefinition.named("protocol")
                .running(context -> {})
                .shards(shards)
                .build();
        return new Registration(job, Once.at(ScheduleId.of("protocol-1"), fireAt),
                MisfirePolicy.FIRE_ONCE_NOW, fireAt);
    }

    private static Claim shard(Claim claim, int index) {
        return new Claim(claim.scheduleId(), claim.jobId(), claim.executionId(),
                claim.scheduledAt(), claim.owner(), claim.leaseUntil(),
                claim.attempt(), index, claim.shardTotal(), claim.catchUpRemaining());
    }

    @Test
    void leaseIsReleasedOnlyAfterEveryShardSettlesAndAllOutcomesCount() {
        InMemoryJobStore store = new InMemoryJobStore();
        Instant now = Instant.now().minusSeconds(5);
        store.register(registration(3, now));
        Claim claim = store.claimDue(now, Duration.ofSeconds(30), 10).get(0);
        Instant next = now.plusSeconds(60);

        store.complete(shard(claim, 0), ExecutionResult.success(), next);
        assertThat(store.state(claim.scheduleId()).owner()).isNotNull();
        assertThat(store.state(claim.scheduleId()).successfulRuns()).isEqualTo(1);

        store.complete(shard(claim, 1), ExecutionResult.success(), next);
        assertThat(store.state(claim.scheduleId()).owner()).isNotNull();
        assertThat(store.state(claim.scheduleId()).successfulRuns()).isEqualTo(2);

        store.complete(shard(claim, 2), ExecutionResult.failure("boom"), next);
        assertThat(store.state(claim.scheduleId()).owner()).isNull();
        assertThat(store.state(claim.scheduleId()).successfulRuns()).isEqualTo(2);
        assertThat(store.state(claim.scheduleId()).failedRuns()).isEqualTo(1);
        assertThat(store.state(claim.scheduleId()).consecutiveFailures()).isEqualTo(claim.attempt());
    }

    @Test
    void staleCompletionCannotOverwriteARecoveredExecution() {
        InMemoryJobStore store = new InMemoryJobStore();
        Instant now = Instant.now().minusSeconds(10);
        store.register(registration(1, now));

        Claim first = store.claimDue(now, Duration.ofMillis(1), 10).get(0);
        Claim recovered = store.recoverExpired(now.plusMillis(5), Duration.ofSeconds(30), 10).get(0);
        assertThat(recovered.executionId()).isNotEqualTo(first.executionId());

        store.complete(first, ExecutionResult.success(), now.plusSeconds(3600));
        assertThat(store.state(first.scheduleId()).successfulRuns()).isZero();

        store.complete(recovered, ExecutionResult.failure("genuine"), now.plusSeconds(60));
        assertThat(store.state(first.scheduleId()).failedRuns()).isEqualTo(1);
        assertThat(store.state(first.scheduleId()).consecutiveFailures()).isEqualTo(2);
    }

    @Test
    void everyClaimAndRecoveryConsumesAnAttempt() {
        InMemoryJobStore store = new InMemoryJobStore();
        Instant now = Instant.now().minusSeconds(10);
        store.register(registration(1, now));
        for (int cycle = 1; cycle <= 4; cycle++) {
            Claim claim = cycle == 1
                    ? store.claimDue(now, Duration.ofMillis(1), 10).get(0)
                    : store.recoverExpired(now.plusMillis(5L * cycle), Duration.ofMillis(1), 10).get(0);
            assertThat(claim.attempt()).isEqualTo(cycle);
            assertThat(store.state(claim.scheduleId()).consecutiveFailures()).isEqualTo(cycle);
        }
    }

    @Test
    void shutdownReleasesEveryLeaseHeldByAnInstance() {
        InMemoryJobStore store = new InMemoryJobStore();
        Instant now = Instant.now().minusSeconds(10);
        store.register(registration(1, now));
        Claim claim = store.claimDue(now, Duration.ofSeconds(30), 10).get(0);
        assertThat(store.state(claim.scheduleId()).owner()).isEqualTo(store.instanceId());

        store.releaseOwner(store.instanceId());

        assertThat(store.state(claim.scheduleId()).owner()).isNull();
        assertThat(store.claimDue(now, Duration.ofSeconds(30), 10)).hasSize(1);
    }

    @Test
    void recoveryDoesNotResumePausedWork() {
        InMemoryJobStore store = new InMemoryJobStore();
        Instant now = Instant.now().minusSeconds(10);
        store.register(registration(1, now));
        Claim first = store.claimDue(now, Duration.ofMillis(1), 10).get(0);
        store.pause(first.scheduleId());

        assertThat(store.recoverExpired(now.plusMillis(5), Duration.ofSeconds(30), 10)).isEmpty();
        assertThat(store.state(first.scheduleId()).paused()).isTrue();
    }

    @Test
    void skipDoesNotResetConsecutiveFailures() {
        InMemoryJobStore store = new InMemoryJobStore();
        Instant now = Instant.now().minusSeconds(10);
        store.register(registration(1, now));
        store.complete(lastClaim(store, now), ExecutionResult.failure("one"), now);
        store.complete(lastClaim(store, now), ExecutionResult.failure("two"), now);
        int before = store.state(ScheduleId.of("protocol-1")).consecutiveFailures();
        assertThat(before).isEqualTo(2);
        store.complete(lastClaim(store, now), ExecutionResult.skipped(), now);
        assertThat(store.state(ScheduleId.of("protocol-1")).consecutiveFailures()).isEqualTo(before);
    }

    private static Claim lastClaim(InMemoryJobStore store, Instant now) {
        List<Claim> claims = store.claimDue(now, Duration.ofSeconds(30), 10);
        return claims.isEmpty() ? null : claims.get(0);
    }
}
