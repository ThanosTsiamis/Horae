package io.github.thanostsiamis.horae.core;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

/**
 * Store-side idempotency dedupe keyed by the execution's idempotency key.
 *
 * <p>{@link #firstSeen(String, Instant)} is atomic: exactly one caller can
 * observe a live key as first seen. Expired keys are reusable. Cleanup is
 * lazy (a periodic sweep plus a hard key cap), so memory stays bounded even
 * if nobody ever calls {@link #cleanup(Instant)} explicitly.</p>
 */
public final class DurableDeduplicator {

    private final ConcurrentHashMap<String, Instant> seen = new ConcurrentHashMap<>();
    private final Supplier<Instant> clock;
    private final int maxKeys;
    private final Duration sweepInterval;
    private final AtomicReference<Instant> nextSweep;

    public DurableDeduplicator() {
        this(Instant::now, 10_000, Duration.ofMinutes(1));
    }

    public DurableDeduplicator(Supplier<Instant> clock, int maxKeys, Duration sweepInterval) {
        this.clock = Objects.requireNonNull(clock, "clock");
        if (maxKeys < 1) {
            throw new IllegalArgumentException("maxKeys must be >= 1");
        }
        Objects.requireNonNull(sweepInterval, "sweepInterval");
        if (sweepInterval.isZero() || sweepInterval.isNegative()) {
            throw new IllegalArgumentException("sweepInterval must be > 0");
        }
        this.maxKeys = maxKeys;
        this.sweepInterval = sweepInterval;
        this.nextSweep = new AtomicReference<>(clock.get().plus(sweepInterval));
    }

    /**
     * @return {@code true} only if the key was not already live; a key whose
     *         expiry is at or before "now" counts as unseen and is replaced
     */
    public boolean firstSeen(String key, Instant expiresAt) {
        Objects.requireNonNull(key, "key");
        Objects.requireNonNull(expiresAt, "expiresAt");
        Instant now = clock.get();
        sweepIfDue(now);

        boolean[] inserted = {false};
        seen.compute(key, (ignored, previous) -> {
            if (previous != null && previous.isAfter(now)) {
                return previous;
            }
            inserted[0] = true;
            return expiresAt;
        });
        enforceBound();
        return inserted[0];
    }

    /** Remove expired entries and enforce the key cap. Returns entries removed. */
    public int cleanup(Instant now) {
        Objects.requireNonNull(now, "now");
        int removed = 0;
        for (Map.Entry<String, Instant> entry : seen.entrySet()) {
            Instant expiry = entry.getValue();
            if (expiry != null && !expiry.isAfter(now) && seen.remove(entry.getKey(), expiry)) {
                removed++;
            }
        }
        removed += enforceBound();
        return removed;
    }

    public int size() {
        return seen.size();
    }

    public int maxKeys() {
        return maxKeys;
    }

    private void sweepIfDue(Instant now) {
        Instant due = nextSweep.get();
        if (now.isBefore(due)) {
            return;
        }
        if (nextSweep.compareAndSet(due, now.plus(sweepInterval))) {
            cleanup(now);
        }
    }

    /** Evict entries with the earliest expiry until at most maxKeys remain. */
    private int enforceBound() {
        int overflow = seen.size() - maxKeys;
        if (overflow <= 0) {
            return 0;
        }
        List<Map.Entry<String, Instant>> entries = new ArrayList<>(seen.entrySet());
        entries.sort(Map.Entry.comparingByValue());
        int removed = 0;
        for (int i = 0; i < overflow && i < entries.size(); i++) {
            Map.Entry<String, Instant> entry = entries.get(i);
            if (seen.remove(entry.getKey(), entry.getValue())) {
                removed++;
            }
        }
        return removed;
    }
}
