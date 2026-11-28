package io.github.thanostsiamis.horae.api;

import java.time.Instant;
import java.util.Optional;

/**
 * A rule for producing fire times. Implementations are immutable and time-zone aware.
 * Fire times are always {@link Instant}s; zones only affect cron evaluation.
 */
public interface Schedule {

    ScheduleId id();

    /** First fire time, computed once at registration. */
    Instant firstFireAt(Instant registeredAt);

    /** Fire time strictly after the previous fire time, or empty for one-shot schedules. */
    Optional<Instant> nextAfter(Instant previousFireAt);

    default boolean repeating() {
        return true;
    }
}
