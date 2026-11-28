package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.cron.Cron;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Schedule decorator that spreads each fire over a bounded "full jitter"
 * delivery window. The delay is a pure function of the schedule id and the
 * underlying fire time, so every node in a fleet computes the same delay for
 * the same fire without coordination, while different fires are spread across
 * the window.
 *
 * <p>The jitter is applied to each fire time produced by the delegate, so it
 * is bounded and deterministic per fire. Delegates such as {@code FixedRate}
 * define their next time relative to the previous fire, so an accumulated
 * offset of at most one window is expected; anchored delegates such as Cron
 * keep their own cadence.</p>
 *
 * <p>Since {@code Cron} is final and must not be edited here, the convenience
 * factory {@link #withFlexibleWindow(Cron, Duration)} mirrors the shape of the
 * {@code Cron.withFlexibleWindow(window)} call site.</p>
 */
public final class FlexibleWindow implements Schedule {

    private final Schedule delegate;
    private final Duration window;
    private final long windowNanos;

    private FlexibleWindow(Schedule delegate, Duration window, long windowNanos) {
        this.delegate = delegate;
        this.window = window;
        this.windowNanos = windowNanos;
    }

    /** Wrap any schedule. */
    public static FlexibleWindow of(Schedule delegate, Duration window) {
        Objects.requireNonNull(delegate, "delegate");
        Objects.requireNonNull(window, "window");
        if (window.isNegative()) {
            throw HoraeException.invalidArgument("flexible window must not be negative");
        }
        final long nanos;
        try {
            nanos = window.toNanos();
        } catch (ArithmeticException overflow) {
            throw HoraeException.invalidArgument("flexible window is too large: " + window);
        }
        return new FlexibleWindow(delegate, window, nanos);
    }

    /**
     * Cron convenience: {@code FlexibleWindow.withFlexibleWindow(cron, window)}.
     * Java cannot add a method to the final {@code Cron} class without editing
     * it, so the convenience lives here instead.
     */
    public static FlexibleWindow withFlexibleWindow(Cron cron, Duration window) {
        return of(cron, window);
    }

    /** Generic form of the convenience factory, for non-Cron schedules. */
    public static FlexibleWindow withFlexibleWindow(Schedule schedule, Duration window) {
        return of(schedule, window);
    }

    public Schedule delegate() {
        return delegate;
    }

    public Duration window() {
        return window;
    }

    @Override
    public ScheduleId id() {
        return delegate.id();
    }

    @Override
    public Instant firstFireAt(Instant registeredAt) {
        return delay(delegate.firstFireAt(Objects.requireNonNull(registeredAt, "registeredAt")));
    }

    @Override
    public Optional<Instant> nextAfter(Instant previousFireAt) {
        Objects.requireNonNull(previousFireAt, "previousFireAt");
        return delegate.nextAfter(previousFireAt).map(nextBase -> {
            Instant delayed = delay(nextBase);
            // Honour Schedule's "strictly after" contract even if a caller
            // uses a window wider than the delegate's period.
            return delayed.isAfter(previousFireAt) ? delayed : previousFireAt.plusNanos(1);
        });
    }

    @Override
    public boolean repeating() {
        return delegate.repeating();
    }

    private Instant delay(Instant baseFireAt) {
        long jitter = jitterNanos(baseFireAt);
        return jitter == 0 ? baseFireAt : baseFireAt.plusNanos(jitter);
    }

    /** Deterministic full jitter in [0, windowNanos). */
    private long jitterNanos(Instant baseFireAt) {
        if (windowNanos == 0) {
            return 0L;
        }
        long hash = 0x9E3779B97F4A7C15L;
        String id = delegate.id().value();
        for (int i = 0; i < id.length(); i++) {
            hash = (hash ^ id.charAt(i)) * 0x100000001B3L;
        }
        hash = mix(hash ^ baseFireAt.getEpochSecond());
        hash = mix(hash ^ baseFireAt.getNano());
        return Math.floorMod(hash, windowNanos);
    }

    /** SplitMix64 finalizer: stable across JVMs and machines, unlike Object.hashCode. */
    private static long mix(long value) {
        long z = value;
        z = (z ^ (z >>> 30)) * 0xBF58476D1CE4E5B9L;
        z = (z ^ (z >>> 27)) * 0x94D049BB133111EBL;
        return z ^ (z >>> 31);
    }

    @Override
    public String toString() {
        return "FlexibleWindow[" + delegate + " window=" + window + "]";
    }
}
