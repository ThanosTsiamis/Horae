package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.DefinitionStore;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

public final class InMemoryDefinitionStore implements DefinitionStore {

    private static final int MAX_ENTRIES = 1_000_000;
    private final ConcurrentHashMap<ScheduleId, StoredSchedule> definitions = new ConcurrentHashMap<>();

    @Override
    public void save(StoredSchedule definition) {
        if (!definitions.containsKey(definition.schedule().id()) && definitions.size() >= MAX_ENTRIES) {
            throw io.github.thanostsiamis.horae.api.HoraeException.invalidArgument("in-memory definition store is full");
        }
        definitions.put(definition.schedule().id(), definition);
    }

    @Override
    public Optional<StoredSchedule> find(ScheduleId id) {
        return Optional.ofNullable(definitions.get(id));
    }

    @Override
    public List<StoredSchedule> list() {
        return List.copyOf(definitions.values());
    }

    @Override
    public List<StoredSchedule> list(String tenant) {
        return definitions.values().stream()
                .filter(definition -> tenant.equals(definition.job().id().tenant()))
                .toList();
    }

    @Override
    public void remove(ScheduleId id) {
        definitions.remove(id);
    }
}
