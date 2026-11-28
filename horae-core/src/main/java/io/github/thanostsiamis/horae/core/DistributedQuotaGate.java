package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.spi.QuotaStore;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Turns a shared QuotaStore into an execution gate for one tenant limit. */
public final class DistributedQuotaGate implements ExecutionGate {

    private final QuotaStore store;
    private final int limit;
    private final Duration window;
    private final Clock clock;

    public DistributedQuotaGate(QuotaStore store, int limit, Duration window) {
        this(store, limit, window, Clock.systemUTC());
    }

    public DistributedQuotaGate(QuotaStore store, int limit, Duration window, Clock clock) {
        if (limit <= 0 || window == null || window.isZero() || window.isNegative()) {
            throw new IllegalArgumentException("limit must be positive and window must be positive");
        }
        this.store = Objects.requireNonNull(store, "store");
        this.limit = limit;
        this.window = window;
        this.clock = clock;
    }

    @Override
    public boolean tryAcquire(String tenant) {
        long windowMillis = window.toMillis();
        Instant windowStart = Instant.ofEpochMilli(
                Math.floorDiv(clock.instant().toEpochMilli(), windowMillis) * windowMillis);
        return store.tryAcquire(tenant == null ? "" : tenant, windowStart, window, limit).allowed();
    }
}
