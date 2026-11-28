package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.JobExecutionContext;

import java.util.Objects;

/** Helpers for deriving shard-scoped contexts from a scheduler-issued context. */
public final class Shards {

    private Shards() {
    }

    public static JobExecutionContext forShard(JobExecutionContext parent, int shardIndex, int shardTotal) {
        Objects.requireNonNull(parent, "parent");
        if (shardTotal < 1 || shardIndex < 0 || shardIndex >= shardTotal) {
            throw io.github.thanostsiamis.horae.api.HoraeException.invalidArgument(
                    "invalid shard " + shardIndex + "/" + shardTotal);
        }
        return new JobExecutionContext(
                parent.jobId(),
                parent.scheduleId(),
                parent.executionId(),
                parent.idempotencyKey() + ":shard:" + shardIndex + "/" + shardTotal,
                parent.scheduledAt(),
                parent.startedAt(),
                parent.data(),
                parent.attempt(),
                parent.maxAttempts(),
                shardIndex,
                shardTotal,
                parent.trace());
    }

    /** Inclusive start of the contiguous partition assigned to a shard. */
    public static int from(int items, int shardIndex, int shardTotal) {
        return (int) ((long) items * shardIndex / shardTotal);
    }

    /** Exclusive end of the contiguous partition assigned to a shard. */
    public static int to(int items, int shardIndex, int shardTotal) {
        return (int) ((long) items * (shardIndex + 1) / shardTotal);
    }
}
