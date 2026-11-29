package io.github.thanostsiamis.horae.api.spi;

import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Instant;
import java.util.UUID;

/**
 * Leased right to execute one shard of one schedule. The store is not held while
 * the job runs; ownership is proven by {@code owner} plus {@code leaseUntil}.
 */
public record Claim(
        ScheduleId scheduleId,
        JobId jobId,
        UUID executionId,
        Instant scheduledAt,
        String owner,
        Instant leaseUntil,
        int attempt,
        int shardIndex,
        int shardTotal,
        int catchUpRemaining,
        UUID fireId) {

    public Claim withShard(int newShardIndex) {
        return new Claim(scheduleId, jobId, executionId, scheduledAt, owner, leaseUntil,
                attempt, newShardIndex, shardTotal, catchUpRemaining, fireId);
    }

    public Claim withCatchUp(int newCatchUpRemaining) {
        return new Claim(scheduleId, jobId, executionId, scheduledAt, owner, leaseUntil,
                attempt, shardIndex, shardTotal, newCatchUpRemaining, fireId);
    }

    public Claim withFireId(UUID newFireId) {
        return new Claim(scheduleId, jobId, executionId, scheduledAt, owner, leaseUntil,
                attempt, shardIndex, shardTotal, catchUpRemaining, newFireId);
    }

    /** Convenience for tests and manual claims; production stores persist a stable id. */
    public Claim(ScheduleId scheduleId, JobId jobId, UUID executionId, Instant scheduledAt,
                 String owner, Instant leaseUntil, int attempt, int shardIndex,
                 int shardTotal, int catchUpRemaining) {
        this(scheduleId, jobId, executionId, scheduledAt, owner, leaseUntil, attempt,
                shardIndex, shardTotal, catchUpRemaining, UUID.randomUUID());
    }
}
