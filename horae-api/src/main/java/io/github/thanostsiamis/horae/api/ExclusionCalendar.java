package io.github.thanostsiamis.horae.api;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

/** Suppresses fire times that fall in an excluded window (holidays, maintenance). */
@FunctionalInterface
public interface ExclusionCalendar {

    boolean isExcluded(Instant instant);

    static ExclusionCalendar none() {
        return instant -> false;
    }

    static ExclusionCalendar combine(ExclusionCalendar... calendars) {
        Objects.requireNonNull(calendars, "calendars");
        List<ExclusionCalendar> copy = List.of(calendars);
        return instant -> copy.stream().anyMatch(c -> c.isExcluded(instant));
    }
}
