package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.cal.CalendarDefinition;
import io.github.thanostsiamis.horae.api.cal.CalendarRule;
import io.github.thanostsiamis.horae.api.cal.CalendarStore;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.DayOfWeek;
import java.time.LocalDate;
import java.time.LocalTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/** JDBC-backed named calendars shared by every pod in the fleet. */
public final class JdbcCalendarStore implements CalendarStore {

    private final DataSource dataSource;

    public JdbcCalendarStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    public void initializeSchema() {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS horae_calendar ("
                    + "name VARCHAR(200) NOT NULL PRIMARY KEY, rules VARCHAR(4000) NOT NULL)");
        } catch (SQLException e) {
            throw HoraeException.store("calendar schema initialization failed", e);
        }
    }

    @Override
    public void save(CalendarDefinition calendar) {
        String encoded = encode(calendar.rules());
        if (encoded.length() > 4000) {
            throw HoraeException.invalidArgument("calendar rules exceed 4000 characters");
        }
        if (find(calendar.name()).isPresent()) {
            execute("UPDATE horae_calendar SET rules = ? WHERE name = ?", statement -> {
                statement.setString(1, encoded);
                statement.setString(2, calendar.name());
            });
        } else {
            try {
                execute("INSERT INTO horae_calendar (name, rules) VALUES (?, ?)", statement -> {
                    statement.setString(1, calendar.name());
                    statement.setString(2, encoded);
                });
            } catch (HoraeException e) {
                // Another pod inserted the same calendar concurrently.
                if (!(e.getCause() instanceof SQLException sql) || sql.getSQLState() == null
                        || !sql.getSQLState().startsWith("23")) {
                    throw e;
                }
                execute("UPDATE horae_calendar SET rules = ? WHERE name = ?", statement -> {
                    statement.setString(1, encoded);
                    statement.setString(2, calendar.name());
                });
            }
        }
    }

    @Override
    public Optional<CalendarDefinition> find(String name) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT rules FROM horae_calendar WHERE name = ?")) {
            statement.setString(1, name);
            try (ResultSet rs = statement.executeQuery()) {
                if (!rs.next()) {
                    return Optional.empty();
                }
                return Optional.of(new CalendarDefinition(name, decode(rs.getString("rules"))));
            }
        } catch (SQLException e) {
            throw HoraeException.store("failed to load calendar", e);
        }
    }

    @Override
    public List<CalendarDefinition> list() {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT name, rules FROM horae_calendar");
             ResultSet rs = statement.executeQuery()) {
            List<CalendarDefinition> result = new ArrayList<>();
            while (rs.next()) {
                result.add(new CalendarDefinition(rs.getString("name"), decode(rs.getString("rules"))));
            }
            return result;
        } catch (SQLException e) {
            throw HoraeException.store("failed to list calendars", e);
        }
    }

    @Override
    public void remove(String name) {
        execute("DELETE FROM horae_calendar WHERE name = ?", statement -> statement.setString(1, name));
    }

    private static String encode(List<CalendarRule> rules) {
        return rules.stream().map(rule -> {
            if (rule instanceof CalendarRule.Holidays holidays) {
                return "H:" + holidays.dates().stream().map(LocalDate::toString).collect(Collectors.joining(","));
            }
            if (rule instanceof CalendarRule.DateRange range) {
                return "R:" + range.from() + "/" + range.to();
            }
            CalendarRule.BusinessHours hours = (CalendarRule.BusinessHours) rule;
            String days = hours.weekdays().stream().map(DayOfWeek::getValue)
                    .map(String::valueOf).collect(Collectors.joining(","));
            return "B:" + days + "@" + hours.start() + "-" + hours.end();
        }).collect(Collectors.joining(";"));
    }

    private static List<CalendarRule> decode(String encoded) {
        if (encoded == null || encoded.isBlank()) {
            return List.of();
        }
        List<CalendarRule> rules = new ArrayList<>();
        for (String part : encoded.split(";")) {
            if (part.startsWith("H:")) {
                Set<LocalDate> dates = part.substring(2).isEmpty() ? Set.of()
                        : Arrays.stream(part.substring(2).split(","))
                        .map(LocalDate::parse).collect(Collectors.toCollection(LinkedHashSet::new));
                rules.add(new CalendarRule.Holidays(dates));
            } else if (part.startsWith("R:")) {
                String[] bounds = part.substring(2).split("/");
                rules.add(new CalendarRule.DateRange(LocalDate.parse(bounds[0]), LocalDate.parse(bounds[1])));
            } else if (part.startsWith("B:")) {
                String[] pieces = part.substring(2).split("@");
                Set<DayOfWeek> days = Arrays.stream(pieces[0].split(","))
                        .map(Integer::parseInt).map(DayOfWeek::of)
                        .collect(Collectors.toCollection(LinkedHashSet::new));
                String[] times = pieces[1].split("-");
                rules.add(new CalendarRule.BusinessHours(days,
                        LocalTime.parse(times[0]), LocalTime.parse(times[1])));
            } else {
                throw HoraeException.store("unknown calendar rule encoding: " + part, null);
            }
        }
        return rules;
    }

    @FunctionalInterface
    private interface Binder {
        void bind(PreparedStatement statement) throws SQLException;
    }

    private void execute(String sql, Binder binder) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("calendar update failed", e);
        }
    }
}
