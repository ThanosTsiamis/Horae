package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Instant;
import java.util.UUID;

final class TestContexts {
    private TestContexts() {
    }

    static JobExecutionContext context(String executionId) {
        return context(executionId, 1);
    }

    static JobExecutionContext context(String executionId, int shards) {
        Instant now = Instant.parse("2026-01-01T00:00:00Z");
        return new JobExecutionContext(
                JobId.of("workflow-test"),
                ScheduleId.of("wf-" + executionId),
                UUID.nameUUIDFromBytes(executionId.getBytes()),
                "key:" + executionId,
                now,
                now,
                JobData.EMPTY,
                1,
                3,
                0,
                shards,
                io.github.thanostsiamis.horae.api.TraceContext.NONE);
    }
}
