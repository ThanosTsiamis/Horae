package io.github.thanostsiamis.horae.api;

import java.time.Duration;

/** Result of a single execution attempt, persisted by the scheduler. */
public record ExecutionOutcome(boolean success, String errorMessage, Duration duration) {

    public static ExecutionOutcome success(Duration duration) {
        return new ExecutionOutcome(true, null, duration);
    }

    public static ExecutionOutcome failure(String errorMessage, Duration duration) {
        return new ExecutionOutcome(false, errorMessage, duration);
    }
}
