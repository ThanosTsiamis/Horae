package io.github.thanostsiamis.horae.api;

import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/** Immutable state handed to a job for one execution attempt. */
public record JobExecutionContext(
        JobId jobId,
        ScheduleId scheduleId,
        UUID executionId,
        String idempotencyKey,
        Instant scheduledAt,
        Instant startedAt,
        JobData data,
        int attempt,
        int maxAttempts,
        int shardIndex,
        int shardTotal,
        TraceContext trace) {

    public JobExecutionContext {
        Objects.requireNonNull(jobId, "jobId");
        Objects.requireNonNull(scheduleId, "scheduleId");
        Objects.requireNonNull(executionId, "executionId");
        Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        Objects.requireNonNull(scheduledAt, "scheduledAt");
        Objects.requireNonNull(startedAt, "startedAt");
        Objects.requireNonNull(data, "data");
        trace = trace == null ? TraceContext.NONE : trace;
    }

    public boolean isLastAttempt() {
        return attempt >= maxAttempts;
    }

    public boolean isSharded() {
        return shardTotal > 1;
    }
}
