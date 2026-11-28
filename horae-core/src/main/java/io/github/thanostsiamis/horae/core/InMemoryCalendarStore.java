package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.cal.CalendarDefinition;
import io.github.thanostsiamis.horae.api.cal.CalendarStore;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/** Process-local calendar store for tests and single-node deployments. */
public final class InMemoryCalendarStore implements CalendarStore {

    private final ConcurrentHashMap<String, CalendarDefinition> calendars = new ConcurrentHashMap<>();

    @Override
    public void save(CalendarDefinition calendar) {
        calendars.put(calendar.name(), calendar);
    }

    @Override
    public Optional<CalendarDefinition> find(String name) {
        return Optional.ofNullable(calendars.get(name));
    }

    @Override
    public List<CalendarDefinition> list() {
        return List.copyOf(calendars.values());
    }

    @Override
    public void remove(String name) {
        calendars.remove(name);
    }
}
