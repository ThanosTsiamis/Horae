package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.HoraeException;

import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.failure.AttemptRecord;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.FailureStore;

import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

/** In-process failure history and dead-letter store for tests and single-node services. */
public final class InMemoryFailureStore implements FailureStore {

    private final List<AttemptRecord> history = new CopyOnWriteArrayList<>();
    private final ConcurrentHashMap<String, DeadLetterEntry> dead = new ConcurrentHashMap<>();
    private static final int MAX_HISTORY = 100_000;
    private static final int MAX_DEAD = 100_000;

    @Override
    public void record(AttemptRecord attempt) {
        if (history.size() >= MAX_HISTORY) {
            throw HoraeException.invalidArgument("in-memory attempt history is full");
        }
        history.add(attempt);
    }

    @Override
    public void deadLetter(DeadLetterEntry entry) {
        if (dead.size() >= MAX_DEAD) {
            throw HoraeException.invalidArgument("in-memory dead-letter store is full");
        }
        dead.put(entry.deadId(), entry);
    }

    @Override
    public Optional<DeadLetterEntry> findDead(String deadId) {
        return Optional.ofNullable(dead.get(deadId));
    }

    @Override
    public List<DeadLetterEntry> listDead() {
        return List.copyOf(dead.values());
    }

    @Override
    public void removeDead(String deadId) {
        dead.remove(deadId);
    }

    @Override
    public int purgeHistoryBefore(java.time.Instant cutoff, int batchLimit) {
        int[] removed = {0};
        history.removeIf(record -> record.endedAt().isBefore(cutoff) && removed[0]++ < batchLimit);
        return removed[0];
    }

    @Override
    public void resetHistory(ScheduleId scheduleId) {
        history.removeIf(record -> record.scheduleId().equals(scheduleId));
    }

    public List<AttemptRecord> history() {
        return new ArrayList<>(history);
    }
}
