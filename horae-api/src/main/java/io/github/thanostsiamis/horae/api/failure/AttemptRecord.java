package io.github.thanostsiamis.horae.api.failure;

import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Instant;

/** Durable history row for one attempt. */
public record AttemptRecord(String executionId, JobId jobId, ScheduleId scheduleId,
                            String idempotencyKey, int attempt, Instant startedAt,
                            Instant endedAt, boolean succeeded, String error, String traceId) {

    public AttemptRecord(String executionId, JobId jobId, ScheduleId scheduleId,
                         String idempotencyKey, int attempt, Instant startedAt,
                         Instant endedAt, boolean succeeded, String error) {
        this(executionId, jobId, scheduleId, idempotencyKey, attempt, startedAt,
                endedAt, succeeded, error, "");
    }
}
