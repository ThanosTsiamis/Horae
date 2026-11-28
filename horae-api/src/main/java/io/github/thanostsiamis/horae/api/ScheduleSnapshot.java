package io.github.thanostsiamis.horae.api;

import java.time.Instant;

/** Read-only view of a schedule's persisted state. */
public record ScheduleSnapshot(
        ScheduleId id,
        JobId jobId,
        String tenant,
        Instant nextFireAt,
        boolean paused,
        String owner,
        int consecutiveFailures,
        long successfulRuns,
        long failedRuns) {
}
