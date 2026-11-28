package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.LockProvider;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Deterministic lock provider for tests and single-process use. Expiry is evaluated
 * against an injectable clock; acquisition, renew and release are atomic under one monitor.
 */
public final class InMemoryLockProvider implements LockProvider {

    private final Clock clock;
    private final Map<String, Entry> locks = new HashMap<>();

    public InMemoryLockProvider() {
        this(Clock.systemUTC());
    }

    public InMemoryLockProvider(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public synchronized Optional<LockHandle> tryLock(String key, String owner, Duration ttl) {
        LockTokens.requireText(key, "key");
        LockTokens.requireText(owner, "owner");
        LockTokens.requirePositive(ttl);
        Instant now = clock.instant();
        Entry existing = locks.get(key);
        if (existing != null && existing.expiresAt.isAfter(now)) {
            return Optional.empty();
        }
        String token = LockTokens.newToken(owner);
        locks.put(key, new Entry(token, now.plus(ttl)));
        return Optional.of(new LeaseHandle(key, owner, token, this::renew, this::release));
    }

    private synchronized boolean renew(String key, String token, Duration ttl) {
        if (ttl.isZero() || ttl.isNegative()) {
            return false;
        }
        Entry entry = locks.get(key);
        Instant now = clock.instant();
        if (entry == null || !entry.token.equals(token) || !entry.expiresAt.isAfter(now)) {
            return false;
        }
        locks.put(key, new Entry(token, now.plus(ttl)));
        return true;
    }

    private synchronized boolean release(String key, String token) {
        Entry entry = locks.get(key);
        if (entry == null) {
            return true;
        }
        if (!entry.token.equals(token)) {
            return false;
        }
        locks.remove(key);
        return true;
    }

    /** True when an unexpired lease is currently recorded for {@code key}. */
    public synchronized boolean isLocked(String key) {
        Entry entry = locks.get(key);
        return entry != null && entry.expiresAt.isAfter(clock.instant());
    }

    /** Expiry timestamp of the recorded lease, if any (including expired ones). */
    public synchronized Optional<Instant> expiresAt(String key) {
        Entry entry = locks.get(key);
        return entry == null ? Optional.empty() : Optional.of(entry.expiresAt);
    }

    @Override
    public synchronized void close() {
        locks.clear();
    }

    private record Entry(String token, Instant expiresAt) {
    }
}
