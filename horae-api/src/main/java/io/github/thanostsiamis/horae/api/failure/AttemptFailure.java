package io.github.thanostsiamis.horae.api.failure;

import java.time.Duration;
import java.time.Instant;

/** Immutable description of a failed attempt, passed to a FailureClassifier. */
public record AttemptFailure(Throwable cause, String exceptionType, String message,
                             Instant failedAt, Duration duration, int attempt) {

    public static AttemptFailure of(Throwable cause, Instant failedAt, Duration duration, int attempt) {
        String message = cause.getMessage();
        return new AttemptFailure(cause, cause.getClass().getName(),
                message == null ? "" : message, failedAt, duration, attempt);
    }
}
