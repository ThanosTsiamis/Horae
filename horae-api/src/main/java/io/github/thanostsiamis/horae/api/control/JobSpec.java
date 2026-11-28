package io.github.thanostsiamis.horae.api.control;

import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.OverlapPolicy;
import io.github.thanostsiamis.horae.api.RetryPolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Duration;
import java.util.List;
import java.util.Objects;

/**
 * Serializable, code-independent job definition. The handler is a name resolved
 * through a {@link JobHandlerRegistry}, so changing a schedule never needs a deploy.
 */
public record JobSpec(
        JobId id,
        String handler,
        JobData data,
        RetryPolicy retryPolicy,
        Duration timeout,
        int maxConcurrency,
        OverlapPolicy overlapPolicy,
        int shards,
        int priority,
        List<String> calendarNames) {

    public JobSpec {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(handler, "handler");
        if (handler.isBlank() || handler.length() > 200) {
            throw new IllegalArgumentException("handler must be 1-200 characters");
        }
        data = data == null ? JobData.EMPTY : data;
        retryPolicy = retryPolicy == null ? RetryPolicy.NONE : retryPolicy;
        overlapPolicy = overlapPolicy == null ? OverlapPolicy.FORBID : overlapPolicy;
        calendarNames = calendarNames == null ? List.of() : List.copyOf(calendarNames);
    }

    public JobDefinition toDefinition(io.github.thanostsiamis.horae.api.Job job) {
        return new JobDefinition(id, job, data, retryPolicy, timeout, maxConcurrency,
                overlapPolicy, shards, priority, calendarNames);
    }

    /** Convenience used by the control plane when declaring a stored schedule. */
    public static StoredSchedule withSchedule(JobSpec job, ScheduleSpec schedule, boolean enabled) {
        return new StoredSchedule(job, schedule, enabled);
    }
}
