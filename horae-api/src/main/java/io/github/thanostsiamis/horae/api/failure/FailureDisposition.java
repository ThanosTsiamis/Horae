package io.github.thanostsiamis.horae.api.failure;

import java.time.Duration;
import java.time.Instant;

/** Decision taken after a failed attempt. */
public sealed interface FailureDisposition permits FailureDisposition.Retry,
        FailureDisposition.FailFast, FailureDisposition.DeadLetter {

    /** Schedule another attempt, optionally at an explicit instant. */
    record Retry(Instant notBefore, Duration backoff) implements FailureDisposition {}

    /** Permanent failure: stop immediately and park the job. */
    record FailFast(String reasonCode) implements FailureDisposition {}

    /** Send straight to the dead-letter store with a reason code. */
    record DeadLetter(String reasonCode, Instant at) implements FailureDisposition {}
}
