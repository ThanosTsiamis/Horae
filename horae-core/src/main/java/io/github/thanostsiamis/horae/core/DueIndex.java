package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentSkipListMap;

/**
 * Ordered index of fire times. Looking up due work is O(log n + k) instead of
 * sorting every registered schedule on every tick.
 */
public final class DueIndex {

    private final ConcurrentSkipListMap<Instant, Set<ScheduleId>> byTime = new ConcurrentSkipListMap<>();
    private final ConcurrentHashMap<ScheduleId, Instant> positions = new ConcurrentHashMap<>();

    public void schedule(ScheduleId id, Instant at) {
        remove(id);
        positions.put(id, at);
        byTime.computeIfAbsent(at, ignored -> ConcurrentHashMap.newKeySet()).add(id);
    }

    public void remove(ScheduleId id) {
        Instant previous = positions.remove(id);
        if (previous == null) {
            return;
        }
        Set<ScheduleId> bucket = byTime.get(previous);
        if (bucket != null) {
            bucket.remove(id);
            if (bucket.isEmpty()) {
                byTime.remove(previous, bucket);
            }
        }
    }

    public List<Map.Entry<ScheduleId, Instant>> due(Instant now, int limit) {
        List<Map.Entry<ScheduleId, Instant>> result = new ArrayList<>();
        for (Map.Entry<Instant, Set<ScheduleId>> bucket : byTime.headMap(now, true).entrySet()) {
            for (ScheduleId id : new HashSet<>(bucket.getValue())) {
                result.add(Map.entry(id, bucket.getKey()));
                if (result.size() >= limit) {
                    return result;
                }
            }
        }
        return result;
    }

    public int size() {
        return positions.size();
    }
}
