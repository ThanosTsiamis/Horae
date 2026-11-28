package io.github.thanostsiamis.horae.api;

import java.time.Duration;
import java.util.Objects;

/** Immutable description of what runs. Sharding fans one definition out across nodes. */
public record JobDefinition(
        JobId id,
        Job task,
        JobData data,
        RetryPolicy retryPolicy,
        Duration timeout,
        int maxConcurrency,
        OverlapPolicy overlapPolicy,
        int shards,
        int priority,
        java.util.List<String> calendarNames) {

    public JobDefinition {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(task, "task");
        Objects.requireNonNull(data, "data");
        Objects.requireNonNull(retryPolicy, "retryPolicy");
        Objects.requireNonNull(overlapPolicy, "overlapPolicy");
        calendarNames = java.util.List.copyOf(calendarNames);
        if (timeout != null && timeout.isNegative()) {
            throw HoraeException.invalidArgument("timeout must not be negative");
        }
        if (maxConcurrency < 1 || maxConcurrency > 100_000) {
            throw HoraeException.invalidArgument("maxConcurrency must be between 1 and 100000");
        }
        if (shards < 1 || shards > 10_000) {
            throw HoraeException.invalidArgument("shards must be between 1 and 10000");
        }
    }

    public boolean disallowConcurrentExecution() {
        return overlapPolicy != OverlapPolicy.ALLOW;
    }

    public static Builder named(String name) {
        return new Builder(JobId.of(name));
    }

    public static Builder named(String group, String name) {
        return new Builder(JobId.named(group, name));
    }

    public static Builder tenant(String group, String name, String tenant) {
        return new Builder(JobId.tenant(group, name, tenant));
    }

    public static final class Builder {
        private final JobId id;
        private Job task;
        private JobData data = JobData.EMPTY;
        private RetryPolicy retryPolicy = RetryPolicy.NONE;
        private Duration timeout;
        private int maxConcurrency = 1;
        private OverlapPolicy overlapPolicy = OverlapPolicy.FORBID;
        private int shards = 1;
        private int priority = 5;
        private java.util.List<String> calendarNames = java.util.List.of();

        private Builder(JobId id) {
            this.id = id;
        }

        public Builder running(Job task) {
            this.task = task;
            return this;
        }

        public Builder withData(JobData data) {
            this.data = data;
            return this;
        }

        public Builder withRetry(RetryPolicy retryPolicy) {
            this.retryPolicy = retryPolicy;
            return this;
        }

        public Builder timeout(Duration timeout) {
            this.timeout = timeout;
            return this;
        }

        public Builder maxConcurrency(int maxConcurrency) {
            this.maxConcurrency = maxConcurrency;
            return this;
        }

        public Builder overlap(OverlapPolicy overlapPolicy) {
            this.overlapPolicy = overlapPolicy;
            return this;
        }

        public Builder allowConcurrentExecution() {
            this.overlapPolicy = OverlapPolicy.ALLOW;
            return this;
        }

        public Builder shards(int shards) {
            this.shards = shards;
            return this;
        }

        public Builder calendars(String... names) {
            this.calendarNames = java.util.List.of(names);
            return this;
        }

        public Builder calendars(java.util.List<String> names) {
            this.calendarNames = java.util.List.copyOf(names);
            return this;
        }

        public Builder priority(int priority) {
            this.priority = priority;
            return this;
        }

        public JobDefinition build() {
            if (task == null) {
                throw HoraeException.invalidArgument("a job must have a task");
            }
            return new JobDefinition(id, task, data, retryPolicy, timeout,
                    maxConcurrency, overlapPolicy, shards, priority, calendarNames);
        }
    }
}
