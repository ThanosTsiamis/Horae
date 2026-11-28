package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.cal.CalendarDefinition;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/** A schedule that suppresses fire times excluded by any of its named calendars. */
public final class CalendarFilteredSchedule implements Schedule {

    private static final int MAX_SKIPPED = 10_000;

    private final Schedule delegate;
    private final ZoneId zone;
    private final List<CalendarDefinition> calendars;

    public CalendarFilteredSchedule(Schedule delegate, ZoneId zone, List<CalendarDefinition> calendars) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.zone = zone == null ? ZoneId.of("UTC") : zone;
        this.calendars = List.copyOf(calendars);
    }

    @Override
    public ScheduleId id() {
        return delegate.id();
    }

    @Override
    public Instant firstFireAt(Instant registeredAt) {
        Instant candidate = delegate.firstFireAt(registeredAt);
        for (int i = 0; i < MAX_SKIPPED && isExcluded(candidate); i++) {
            Optional<Instant> next = delegate.nextAfter(candidate);
            if (next.isEmpty()) {
                return candidate;
            }
            candidate = next.get();
        }
        return candidate;
    }

    @Override
    public Optional<Instant> nextAfter(Instant previousFireAt) {
        Optional<Instant> candidate = delegate.nextAfter(previousFireAt);
        for (int i = 0; i < MAX_SKIPPED && candidate.isPresent() && isExcluded(candidate.get()); i++) {
            candidate = delegate.nextAfter(candidate.get());
        }
        return candidate.isPresent() && isExcluded(candidate.get()) ? Optional.empty() : candidate;
    }

    private boolean isExcluded(Instant instant) {
        ZonedDateTime zoned = instant.atZone(zone);
        return calendars.stream().anyMatch(calendar -> calendar.excludes(zoned));
    }

    @Override
    public boolean repeating() {
        return delegate.repeating();
    }
}
