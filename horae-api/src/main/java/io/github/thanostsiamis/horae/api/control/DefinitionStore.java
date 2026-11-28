package io.github.thanostsiamis.horae.api.control;

import io.github.thanostsiamis.horae.api.ScheduleId;

import java.util.List;
import java.util.Optional;

/** Persistent store for declarative schedule definitions. */
public interface DefinitionStore extends AutoCloseable {

    void save(StoredSchedule definition);

    Optional<StoredSchedule> find(ScheduleId id);

    List<StoredSchedule> list();

    List<StoredSchedule> list(String tenant);

    default List<StoredSchedule> list(String tenant, int limit, long offset) {
        return list(tenant).stream().skip(Math.max(0, offset)).limit(Math.max(0, limit)).toList();
    }

    default long count(String tenant) {
        return list(tenant).size();
    }

    void remove(ScheduleId id);

    @Override
    default void close() {
    }
}
