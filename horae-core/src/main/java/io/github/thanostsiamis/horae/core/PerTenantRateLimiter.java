package io.github.thanostsiamis.horae.core;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.LongSupplier;

/**
 * Thread-safe token bucket per tenant. Each tenant starts with a full burst
 * and refills continuously at the configured rate; tenants are completely
 * isolated from each other.
 *
 * <p>The clock is injectable (nanoseconds) so refill behaviour can be tested
 * deterministically without sleeping.</p>
 */
public final class PerTenantRateLimiter implements ExecutionGate {

    private final double tokensPerSecond;
    private final long capacity;
    private final LongSupplier nanoClock;
    private final ConcurrentHashMap<String, Bucket> buckets = new ConcurrentHashMap<>();

    public PerTenantRateLimiter(double tokensPerSecond, long burstCapacity) {
        this(tokensPerSecond, burstCapacity, System::nanoTime);
    }

    public PerTenantRateLimiter(double tokensPerSecond, long burstCapacity, LongSupplier nanoClock) {
        if (!Double.isFinite(tokensPerSecond) || tokensPerSecond <= 0.0) {
            throw new IllegalArgumentException("tokensPerSecond must be finite and > 0");
        }
        if (burstCapacity < 1) {
            throw new IllegalArgumentException("burstCapacity must be >= 1");
        }
        this.tokensPerSecond = tokensPerSecond;
        this.capacity = burstCapacity;
        this.nanoClock = Objects.requireNonNull(nanoClock, "nanoClock");
    }

    public static PerTenantRateLimiter perSecond(double tokensPerSecond, long burstCapacity) {
        return new PerTenantRateLimiter(tokensPerSecond, burstCapacity);
    }

    /** Convenience for rates expressed as N permits per period. */
    public static PerTenantRateLimiter per(Duration period, long permitsPerPeriod, long burstCapacity) {
        Objects.requireNonNull(period, "period");
        if (period.isZero() || period.isNegative() || permitsPerPeriod < 1) {
            throw new IllegalArgumentException("period must be > 0 and permitsPerPeriod must be >= 1");
        }
        double rate = permitsPerPeriod * 1_000_000_000.0 / period.toNanos();
        return new PerTenantRateLimiter(rate, burstCapacity);
    }

    @Override
    public boolean tryAcquire(String tenant) {
        Objects.requireNonNull(tenant, "tenant");
        long now = nanoClock.getAsLong();
        Bucket bucket = buckets.computeIfAbsent(tenant, ignored -> new Bucket(capacity, now));
        return bucket.tryAcquire(now, tokensPerSecond, capacity);
    }

    /** Number of tenants that currently have a bucket. */
    public int activeTenants() {
        return buckets.size();
    }

    /** Drop a tenant's bucket (e.g. when the tenant is offboarded). */
    public void reset(String tenant) {
        buckets.remove(tenant);
    }

    public double tokensPerSecond() {
        return tokensPerSecond;
    }

    public long burstCapacity() {
        return capacity;
    }

    private static final class Bucket {
        private double tokens;
        private long lastRefillNanos;

        private Bucket(long capacity, long now) {
            this.tokens = capacity;
            this.lastRefillNanos = now;
        }

        synchronized boolean tryAcquire(long now, double rate, long capacity) {
            if (now > lastRefillNanos) {
                double elapsedSeconds = (now - lastRefillNanos) / 1_000_000_000.0;
                tokens = Math.min((double) capacity, tokens + elapsedSeconds * rate);
                lastRefillNanos = now;
            }
            if (tokens < 1.0) {
                return false;
            }
            tokens -= 1.0;
            return true;
        }
    }
}
