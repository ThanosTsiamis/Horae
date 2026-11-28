package io.github.thanostsiamis.horae.api;

import java.time.Duration;
import java.time.Instant;
import java.util.UUID;

/** Observability hook. All methods are no-ops by default; implement only what you need. */
public interface JobListener {

    default void onRegistered(JobDefinition job, Schedule schedule) {}

    default void onClaimed(ScheduleId scheduleId, UUID executionId) {}

    default void onStarted(JobExecutionContext context) {}

    default void onSucceeded(JobExecutionContext context, Duration duration) {}

    default void onFailed(JobExecutionContext context, Throwable failure, Duration duration) {}

    default void onMisfire(ScheduleId scheduleId, Instant scheduledAt, MisfirePolicy policy) {}

    default void onSkipped(ScheduleId scheduleId, Instant scheduledAt) {}

    default void onCancelled(UUID executionId) {}
}
