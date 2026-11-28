package io.github.thanostsiamis.horae.workflow;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.locks.LockSupport;

/**
 * A deadline that lives in a {@link CheckpointStore}, not in heap memory.
 *
 * <p>The deadline is frozen on first use under a key derived from the execution
 * and timer ids. Rebuilding the timer after a restart with a different computed
 * deadline therefore resumes the original deadline instead of restarting the
 * wait. {@link #await()} parks the current (typically virtual) thread for short
 * slices, so it works both in-process and after replay.</p>
 */
public class DurableTimer {

    private static final java.util.concurrent.ConcurrentHashMap<String, Object> FREEZE_LOCKS =
            new java.util.concurrent.ConcurrentHashMap<>();

    private static final String KEY_PREFIX = "durable-timer:";

    private final CheckpointStore store;
    private final String executionId;
    private final String timerId;
    private final Clock clock;
    private final Instant initialDeadline;
    private final String key;
    private final String idempotencyKey;
    private volatile Instant deadline;

    public DurableTimer(CheckpointStore store, String executionId, String timerId,
                        Clock clock, Duration delay) {
        this(store, executionId, timerId, clock,
                Objects.requireNonNull(clock, "clock").instant().plus(Objects.requireNonNull(delay, "delay")));
    }

    public DurableTimer(CheckpointStore store, String executionId, String timerId, Duration delay) {
        this(store, executionId, timerId, Clock.systemUTC(), delay);
    }

    public DurableTimer(CheckpointStore store, String executionId, String timerId,
                        Clock clock, Instant initialDeadline) {
        this.store = Objects.requireNonNull(store, "store");
        this.executionId = Objects.requireNonNull(executionId, "executionId");
        this.timerId = Objects.requireNonNull(timerId, "timerId");
        this.clock = Objects.requireNonNull(clock, "clock");
        this.initialDeadline = Objects.requireNonNull(initialDeadline, "initialDeadline");
        this.key = KEY_PREFIX + timerId;
        this.idempotencyKey = "timer:" + executionId + ":" + timerId;
    }

    /** Loads the persisted deadline or freezes the computed one on first use. */
    public Instant deadline() {
        Instant resolved = deadline;
        if (resolved == null) {
            synchronized (FREEZE_LOCKS.computeIfAbsent(
                    System.identityHashCode(store) + ":" + executionId + ":" + key,
                    ignored -> new Object())) {
            Optional<byte[]> stored = store.load(executionId, key);
            if (stored.isPresent()) {
                resolved = Instant.parse(new String(stored.get(), StandardCharsets.UTF_8));
            } else {
                resolved = initialDeadline;
                store.save(executionId, key,
                        resolved.toString().getBytes(StandardCharsets.UTF_8), idempotencyKey);
            }
            deadline = resolved;
            }
        }
        return resolved;
    }

    public boolean isExpired() {
        return !clock.instant().isBefore(deadline());
    }

    public Duration remaining() {
        Duration left = Duration.between(clock.instant(), deadline());
        return left.isNegative() ? Duration.ZERO : left;
    }

    /** Parks until the persisted deadline, in slices so replays can re-check state. */
    public void await() {
        while (!isExpired()) {
            long nanos = Math.min(remaining().toNanos(), 1_000_000L);
            LockSupport.parkNanos(Math.max(1L, nanos));
        }
    }

    public String timerId() {
        return timerId;
    }
}
