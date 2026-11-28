package io.github.thanostsiamis.horae.ops.config;

import io.github.thanostsiamis.horae.api.Job;
import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.OverlapPolicy;
import io.github.thanostsiamis.horae.api.RetryPolicy;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Duration;

/** A parsed JSON schedule, independent of the job resolver and of Horae. */
public record ScheduleDefinition(
        ScheduleId id,
        JobId jobId,
        String jobName,
        Schedule schedule,
        MisfirePolicy misfirePolicy,
        RetryPolicy retryPolicy,
        Duration timeout,
        JobData data,
        int maxConcurrency,
        OverlapPolicy overlapPolicy,
        int shards,
        int priority) {

    public JobDefinition toJobDefinition(Job task) {
        return new JobDefinition(jobId, task, data, retryPolicy, timeout,
                maxConcurrency, overlapPolicy, shards, priority, java.util.List.of());
    }
}
