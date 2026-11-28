package io.github.thanostsiamis.horae.api.spi;

import java.time.Instant;

/** Result of a fleet-wide quota check. */
public record QuotaDecision(boolean allowed, Instant resetAt) {

    public static QuotaDecision allowed(Instant resetAt) {
        return new QuotaDecision(true, resetAt);
    }

    public static QuotaDecision denied(Instant resetAt) {
        return new QuotaDecision(false, resetAt);
    }
}
