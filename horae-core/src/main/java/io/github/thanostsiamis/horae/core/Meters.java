package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.JobId;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;

    record Meters(Counter skipped, Counter retries, Timer success, Timer failure) {
        Meters(MeterRegistry registry, JobId jobId) {
            this(registry.counter("horae.executions.skipped", "tenant", jobId.tenant()),
                    registry.counter("horae.executions.retries", "tenant", jobId.tenant()),
                    registry.timer("horae.execution.duration", "tenant", jobId.tenant(), "outcome", "success"),
                    registry.timer("horae.execution.duration", "tenant", jobId.tenant(), "outcome", "failure"));
        }
    }
