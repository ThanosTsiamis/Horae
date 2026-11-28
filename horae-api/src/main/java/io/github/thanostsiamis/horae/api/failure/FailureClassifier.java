package io.github.thanostsiamis.horae.api.failure;

import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.RetryPolicy;

/** Decides whether a failure is transient. The default retries everything. */
@FunctionalInterface
public interface FailureClassifier {

    FailureDisposition classify(JobExecutionContext context, AttemptFailure failure);

    static FailureClassifier of(RetryPolicy policy) {
        return (context, failure) -> policy.nextDelay(failure.attempt())
                .map(delay -> (FailureDisposition) new FailureDisposition.Retry(
                        failure.failedAt().plus(delay), delay))
                .orElseGet(() -> new FailureDisposition.DeadLetter(
                        "MAX_ATTEMPTS", failure.failedAt()));
    }

    /** Fatal on Error subclasses and on exceptions marked non-retryable by name convention. */
    static FailureClassifier conservative(RetryPolicy policy) {
        return (context, failure) -> {
            Throwable cause = failure.cause();
            if (cause instanceof Error || cause.getClass().getName().contains("NonRetryable")) {
                return new FailureDisposition.FailFast("FATAL");
            }
            return of(policy).classify(context, failure);
        };
    }
}
