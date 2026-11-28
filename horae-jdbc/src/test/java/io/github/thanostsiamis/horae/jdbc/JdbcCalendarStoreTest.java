package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.cal.CalendarDefinition;
import io.github.thanostsiamis.horae.api.cal.CalendarRule;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.List;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcCalendarStoreTest {

    private JdbcDataSource source() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:horae-cal-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        return ds;
    }

    @Test
    void calendarsAreVisibleAcrossNodes() {
        JdbcDataSource ds = source();
        JdbcCalendarStore nodeA = new JdbcCalendarStore(ds);
        JdbcCalendarStore nodeB = new JdbcCalendarStore(ds);
        nodeA.initializeSchema();

        nodeA.save(new CalendarDefinition("holidays", List.of(
                new CalendarRule.Holidays(Set.of(LocalDate.parse("2026-12-25"))))));
        nodeA.save(new CalendarDefinition("hours", List.of(
                new CalendarRule.BusinessHours(Set.of(DayOfWeek.MONDAY),
                        LocalTime.of(9, 0), LocalTime.of(17, 0)))));

        assertThat(nodeB.find("holidays")).isPresent();
        assertThat(nodeB.find("holidays").orElseThrow().rules().get(0))
                .isEqualTo(new CalendarRule.Holidays(Set.of(LocalDate.parse("2026-12-25"))));
        assertThat(nodeB.list()).hasSize(2);

        nodeB.save(new CalendarDefinition("holidays", List.of(
                new CalendarRule.DateRange(LocalDate.parse("2026-01-01"), LocalDate.parse("2026-01-02")))));
        assertThat(nodeA.find("holidays").orElseThrow().rules().get(0))
                .isInstanceOf(CalendarRule.DateRange.class);

        nodeA.remove("hours");
        assertThat(nodeB.list()).hasSize(1);
    }
}
