package io.github.thanostsiamis.horae.api.cal;

import java.util.List;
import java.util.Optional;

/** Persistent store for named calendars shared by every pod. */
public interface CalendarStore extends AutoCloseable {

    void save(CalendarDefinition calendar);

    Optional<CalendarDefinition> find(String name);

    List<CalendarDefinition> list();

    void remove(String name);

    @Override
    default void close() {
    }
}
