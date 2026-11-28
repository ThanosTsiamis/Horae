package io.github.thanostsiamis.horae.api.failure;

import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Instant;

/**
 * Terminal failure record. {@code exhaustedCondition} uses the vocabulary made
 * popular by EventBridge: MAX_ATTEMPTS, FATAL, DEAD_LETTER, POISON.
 */
public record DeadLetterEntry(String deadId, JobId jobId, ScheduleId scheduleId,
                              String idempotencyKey, String error, int attempts,
                              String exhaustedCondition, Instant deadLetteredAt,
                              Instant expiresAt, String traceId) {

    public DeadLetterEntry(String deadId, JobId jobId, ScheduleId scheduleId,
                           String idempotencyKey, String error, int attempts,
                           String exhaustedCondition, Instant deadLetteredAt, Instant expiresAt) {
        this(deadId, jobId, scheduleId, idempotencyKey, error, attempts,
                exhaustedCondition, deadLetteredAt, expiresAt, "");
    }
}
