package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.spi.QuotaDecision;
import io.github.thanostsiamis.horae.api.spi.QuotaStore;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.ConcurrentHashMap;

/** Process-local quota store for tests and single-node deployments. */
public final class InMemoryQuotaStore implements QuotaStore {

    private final ConcurrentHashMap<String, State> states = new ConcurrentHashMap<>();

    @Override
    public QuotaDecision tryAcquire(String tenant, Instant windowStart, Duration window, int limit) {
        if (limit <= 0) {
            return QuotaDecision.allowed(windowStart.plus(window));
        }
        State state = states.compute(tenant, (key, existing) -> {
            if (existing == null || !existing.windowStart.equals(windowStart)) {
                return new State(windowStart, 1);
            }
            return new State(windowStart, existing.used + 1);
        });
        Instant resetAt = windowStart.plus(window);
        return state.used <= limit ? QuotaDecision.allowed(resetAt) : QuotaDecision.denied(resetAt);
    }

    private record State(Instant windowStart, int used) {
    }
}
