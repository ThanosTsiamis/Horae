package io.github.thanostsiamis.horae.api.cal;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.Set;

/** Rules that suppress fire times. A named calendar is a set of these. */
public sealed interface CalendarRule permits CalendarRule.Holidays,
        CalendarRule.DateRange, CalendarRule.BusinessHours {

    /** Specific dates, normally public holidays. */
    record Holidays(Set<LocalDate> dates) implements CalendarRule {
        public Holidays {
            dates = Set.copyOf(dates);
        }
    }

    /** Inclusive date range, e.g. a company shutdown. */
    record DateRange(LocalDate from, LocalDate to) implements CalendarRule {
        public DateRange {
            if (from.isAfter(to)) {
                throw new IllegalArgumentException("from must not be after to");
            }
        }
    }

    /**
     * Excludes everything outside the given wall-clock window on the given weekdays.
     * Used for business-hours calendars.
     */
    record BusinessHours(Set<DayOfWeek> weekdays, LocalTime start, LocalTime end) implements CalendarRule {
        public BusinessHours {
            weekdays = Set.copyOf(weekdays);
            if (!start.isBefore(end)) {
                throw new IllegalArgumentException("start must be before end");
            }
        }
    }
}
