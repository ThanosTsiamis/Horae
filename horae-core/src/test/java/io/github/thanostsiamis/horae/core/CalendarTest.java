package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.cal.CalendarDefinition;
import io.github.thanostsiamis.horae.api.cal.CalendarRule;
import org.junit.jupiter.api.Test;

import java.time.DayOfWeek;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalTime;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class CalendarTest {

    @Test
    void holidayRuleExcludesOnlyGivenDates() {
        CalendarDefinition calendar = new CalendarDefinition("holidays", List.of(
                new CalendarRule.Holidays(Set.of(LocalDate.parse("2026-12-25")))));
        assertThat(calendar.excludes(ZonedDateTime.parse("2026-12-25T10:00:00Z"))).isTrue();
        assertThat(calendar.excludes(ZonedDateTime.parse("2026-12-26T10:00:00Z"))).isFalse();
    }

    @Test
    void dateRangeIsInclusive() {
        CalendarDefinition calendar = new CalendarDefinition("shutdown", List.of(
                new CalendarRule.DateRange(LocalDate.parse("2026-08-01"), LocalDate.parse("2026-08-15"))));
        assertThat(calendar.excludes(ZonedDateTime.parse("2026-08-01T00:00:00Z"))).isTrue();
        assertThat(calendar.excludes(ZonedDateTime.parse("2026-08-15T23:00:00Z"))).isTrue();
        assertThat(calendar.excludes(ZonedDateTime.parse("2026-08-16T00:00:00Z"))).isFalse();
    }

    @Test
    void businessHoursExcludeNightsAndWeekends() {
        CalendarDefinition calendar = new CalendarDefinition("hours", List.of(
                new CalendarRule.BusinessHours(
                        Set.of(DayOfWeek.MONDAY, DayOfWeek.TUESDAY, DayOfWeek.WEDNESDAY,
                                DayOfWeek.THURSDAY, DayOfWeek.FRIDAY),
                        LocalTime.of(9, 0), LocalTime.of(17, 0))));
        // 2026-01-02 is a Friday
        assertThat(calendar.excludes(ZonedDateTime.parse("2026-01-02T10:00:00Z"))).isFalse();
        assertThat(calendar.excludes(ZonedDateTime.parse("2026-01-02T20:00:00Z"))).isTrue();
        assertThat(calendar.excludes(ZonedDateTime.parse("2026-01-03T10:00:00Z"))).isTrue();
    }

    @Test
    void calendarStoreRoundTrips() {
        InMemoryCalendarStore store = new InMemoryCalendarStore();
        store.save(new CalendarDefinition("h", List.of(
                new CalendarRule.Holidays(Set.of(LocalDate.parse("2026-01-01"))))));
        assertThat(store.find("h")).isPresent();
        assertThat(store.list()).hasSize(1);
        store.remove("h");
        assertThat(store.find("h")).isEmpty();
    }

    @Test
    void filteredScheduleSkipsExcludedFireTimes() {
        FixedRate delegate = FixedRate.every(ScheduleId.of("daily"), Duration.ofDays(1));
        CalendarDefinition calendar = new CalendarDefinition("one-day", List.of(
                new CalendarRule.DateRange(LocalDate.parse("2026-03-02"), LocalDate.parse("2026-03-02"))));
        CalendarFilteredSchedule filtered =
                new CalendarFilteredSchedule(delegate, ZoneId.of("UTC"), List.of(calendar));

        Instant before = Instant.parse("2026-03-01T10:00:00Z");
        assertThat(filtered.nextAfter(before)).contains(Instant.parse("2026-03-03T10:00:00Z"));
    }

    @Test
    void jobWithFullyExcludingCalendarNeverRuns() throws Exception {
        InMemoryCalendarStore calendars = new InMemoryCalendarStore();
        calendars.save(new CalendarDefinition("all", List.of(
                new CalendarRule.DateRange(LocalDate.parse("2020-01-01"), LocalDate.parse("2035-01-01")))));
        DefaultHorae horae = DefaultHorae.builder()
                .calendarStore(calendars)
                .tickInterval(Duration.ofMillis(10))
                .build();
        try {
            horae.start();
            AtomicInteger runs = new AtomicInteger();
            CountDownLatch ignored = new CountDownLatch(1);
            JobDefinition job = JobDefinition.named("excluded")
                    .running(context -> {
                        runs.incrementAndGet();
                        ignored.countDown();
                    })
                    .calendars("all")
                    .build();
            horae.schedule(job, FixedRate.every(ScheduleId.of("excluded-1"), Duration.ofMillis(20)),
                    MisfirePolicy.SKIP);
            Thread.sleep(250);
            assertThat(runs.get()).isZero();
        } finally {
            horae.close();
        }
    }
}
