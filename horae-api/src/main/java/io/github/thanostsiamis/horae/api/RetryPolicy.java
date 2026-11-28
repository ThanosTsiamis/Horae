package io.github.thanostsiamis.horae.api;

import java.time.Duration;
import java.util.Optional;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Deterministic or fully-jittered backoff. Deterministic variants are the default
 * so tests stay reproducible; jittered variants are what large fleets should use.
 */
public record RetryPolicy(Kind kind, Duration baseDelay, int maxAttempts, Duration maxDelay, boolean jitter) {

    public enum Kind { NONE, FIXED, EXPONENTIAL }

    public static final RetryPolicy NONE =
            new RetryPolicy(Kind.NONE, Duration.ZERO, 1, Duration.ZERO, false);

    public RetryPolicy {
        if (kind == null || baseDelay == null || maxDelay == null) {
            throw HoraeException.invalidArgument("retry policy fields must not be null");
        }
        if (maxAttempts < 1 || maxAttempts > 1000 || baseDelay.isNegative() || maxDelay.isNegative()) {
            throw HoraeException.invalidArgument("invalid retry policy bounds");
        }
    }

    public static RetryPolicy fixed(Duration delay, int maxAttempts) {
        return new RetryPolicy(Kind.FIXED, delay, maxAttempts, delay, false);
    }

    public static RetryPolicy fixedWithJitter(Duration delay, int maxAttempts) {
        return new RetryPolicy(Kind.FIXED, delay, maxAttempts, delay, true);
    }

    public static RetryPolicy exponential(Duration initialDelay, int maxAttempts) {
        return new RetryPolicy(Kind.EXPONENTIAL, initialDelay, maxAttempts, Duration.ofMinutes(10), false);
    }

    public static RetryPolicy exponential(Duration initialDelay, Duration maxDelay, int maxAttempts) {
        return new RetryPolicy(Kind.EXPONENTIAL, initialDelay, maxAttempts, maxDelay, false);
    }

    public static RetryPolicy exponentialWithJitter(Duration initialDelay, Duration maxDelay, int maxAttempts) {
        return new RetryPolicy(Kind.EXPONENTIAL, initialDelay, maxAttempts, maxDelay, true);
    }

    /** Delay before the attempt after {@code failedAttempt} (1-based), or empty when exhausted. */
    public Optional<Duration> nextDelay(int failedAttempt) {
        if (kind == Kind.NONE || failedAttempt >= maxAttempts) {
            return Optional.empty();
        }
        long millis = Math.max(1, baseDelay.toMillis());
        long cap = Math.max(millis, maxDelay.toMillis());
        if (kind == Kind.EXPONENTIAL) {
            for (int i = 1; i < failedAttempt && millis < cap; i++) {
                millis = millis > cap / 2 ? cap : millis * 2;
            }
        }
        if (jitter && millis > 1) {
            millis = ThreadLocalRandom.current().nextLong(1, millis + 1);
        }
        return Optional.of(Duration.ofMillis(Math.min(millis, cap)));
    }
}
