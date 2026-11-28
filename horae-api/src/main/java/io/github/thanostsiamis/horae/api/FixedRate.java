package io.github.thanostsiamis.horae.api;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

/** Fixed-rate schedule with an optional initial delay. */
public record FixedRate(ScheduleId id, Duration initialDelay, Duration period) implements Schedule {

    public FixedRate {
        if (id == null || initialDelay == null || period == null) {
            throw HoraeException.invalidArgument("id, initialDelay and period are required");
        }
        if (initialDelay.isNegative() || period.isZero() || period.isNegative()) {
            throw HoraeException.invalidArgument("initialDelay must be >= 0 and period must be > 0");
        }
    }

    public static FixedRate every(ScheduleId id, Duration period) {
        return new FixedRate(id, Duration.ZERO, period);
    }

    public static FixedRate after(ScheduleId id, Duration initialDelay, Duration period) {
        return new FixedRate(id, initialDelay, period);
    }

    @Override
    public Instant firstFireAt(Instant registeredAt) {
        return registeredAt.plus(initialDelay);
    }

    @Override
    public Optional<Instant> nextAfter(Instant previousFireAt) {
        return Optional.of(previousFireAt.plus(period));
    }
}
