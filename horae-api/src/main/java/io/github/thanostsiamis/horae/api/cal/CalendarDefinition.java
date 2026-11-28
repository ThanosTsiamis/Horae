package io.github.thanostsiamis.horae.api.cal;

import java.util.List;
import java.util.Objects;

/** A named, reusable, persistent exclusion calendar. */
public record CalendarDefinition(String name, List<CalendarRule> rules) {

    public CalendarDefinition {
        Objects.requireNonNull(name, "name");
        if (name.isBlank() || name.length() > 200) {
            throw new IllegalArgumentException("calendar name must be 1-200 characters");
        }
        rules = List.copyOf(rules);
    }

    public boolean excludes(java.time.ZonedDateTime instant) {
        for (CalendarRule rule : rules) {
            if (rule instanceof CalendarRule.Holidays holidays
                    && holidays.dates().contains(instant.toLocalDate())) {
                return true;
            }
            if (rule instanceof CalendarRule.DateRange range
                    && !instant.toLocalDate().isBefore(range.from())
                    && !instant.toLocalDate().isAfter(range.to())) {
                return true;
            }
            if (rule instanceof CalendarRule.BusinessHours hours) {
                if (!hours.weekdays().contains(instant.getDayOfWeek())) {
                    return true;
                }
                java.time.LocalTime time = instant.toLocalTime();
                if (time.isBefore(hours.start()) || time.isAfter(hours.end())) {
                    return true;
                }
            }
        }
        return false;
    }
}
