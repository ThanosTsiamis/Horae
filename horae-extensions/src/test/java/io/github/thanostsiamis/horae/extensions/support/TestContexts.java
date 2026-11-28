package io.github.thanostsiamis.horae.extensions.support;

import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Instant;
import java.util.UUID;

public final class TestContexts {
    private TestContexts() {
    }

    public static JobExecutionContext context(String name) {
        Instant at = Instant.parse("2026-01-01T00:00:00Z");
        return new JobExecutionContext(
                JobId.of(name), ScheduleId.of("schedule-" + name), UUID.nameUUIDFromBytes(name.getBytes()),
                "idem-" + name, at, at.plusMillis(50), JobData.EMPTY, 1, 3, 0, 1, io.github.thanostsiamis.horae.api.TraceContext.NONE);
    }
}
