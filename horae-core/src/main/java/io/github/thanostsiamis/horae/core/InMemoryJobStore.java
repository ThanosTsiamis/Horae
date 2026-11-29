package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.ExecutionResult;
import io.github.thanostsiamis.horae.api.spi.JobStore;
import io.github.thanostsiamis.horae.api.spi.Registration;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;

/**
 * In-memory store with the same fencing and shard semantics as the JDBC store.
 * All state transitions are synchronized so several nodes sharing one instance
 * cannot double-claim.
 */
public final class InMemoryJobStore implements JobStore {

    private final String instanceId = UUID.randomUUID().toString();
    private final ConcurrentHashMap<ScheduleId, Entry> entries = new ConcurrentHashMap<>();
    private static final int MAX_ENTRIES = 1_000_000;
    private final DueIndex dueIndex = new DueIndex();
    private volatile boolean closed;

    private record Entry(
            Registration registration,
            Instant nextFireAt,
            boolean paused,
            String owner,
            Instant leaseUntil,
            String activeExecutionId,
            int completedShards,
            int failures,
            long successfulRuns,
            long failedRuns,
            int catchUpRemaining,
            UUID fireId) {
    }

    @Override
    public String instanceId() {
        return instanceId;
    }

    @Override
    public long count() {
        return entries.size();
    }

    @Override
    public void register(Registration registration) {
        ensureOpen();
        synchronized (entries) {
            registerLocked(registration);
        }
    }

    private void registerLocked(Registration registration) {
        if (entries.size() >= MAX_ENTRIES) {
            throw HoraeException.invalidArgument("in-memory job store is full");
        }
        Entry entry = new Entry(registration, registration.firstFireAt(), false,
                null, null, null, 0, 0, 0, 0, 0, null);
        if (entries.putIfAbsent(registration.schedule().id(), entry) != null) {
            throw HoraeException.alreadyExists("schedule already registered: " + registration.schedule().id());
        }
        dueIndex.schedule(registration.schedule().id(), entry.nextFireAt());
    }

    @Override
    public boolean registerIfAbsent(Registration registration) {
        ensureOpen();
        synchronized (entries) {
            return registerIfAbsentLocked(registration);
        }
    }

    private boolean registerIfAbsentLocked(Registration registration) {
        boolean inserted = entries.putIfAbsent(registration.schedule().id(),
                new Entry(registration, registration.firstFireAt(), false,
                        null, null, null, 0, 0, 0, 0, 0, null)) == null;
        if (inserted) {
            dueIndex.schedule(registration.schedule().id(), registration.firstFireAt());
        }
        return inserted;
    }

    @Override
    public void unregister(ScheduleId id) {
        synchronized (entries) {
            entries.remove(id);
            dueIndex.remove(id);
        }
    }

    @Override
    public List<Claim> claimDue(Instant now, Duration leaseDuration, int limit) {
        ensureOpen();
        List<Claim> claims = new ArrayList<>();
        synchronized (entries) {
            List<Entry> candidates = dueIndex.due(now, Math.max(limit * 4, limit)).stream()
                    .map(hit -> entries.get(hit.getKey()))
                    .filter(java.util.Objects::nonNull)
                    .filter(entry -> !entry.paused())
                    .filter(entry -> entry.owner() == null || entry.leaseUntil().isBefore(now))
                    .sorted(Comparator.comparingInt((Entry e) -> e.registration().job().priority()).reversed()
                            .thenComparing(Entry::nextFireAt))
                    .limit(limit)
                    .toList();
            for (Entry entry : candidates) {
                ScheduleId id = entry.registration().schedule().id();
                Instant leaseUntil = now.plus(leaseDuration);
                int attempt = entry.failures() + 1;
                String executionId = UUID.randomUUID().toString();
                UUID fireId = entry.fireId() == null ? UUID.randomUUID() : entry.fireId();
                Claim claim = new Claim(id, entry.registration().job().id(), UUID.fromString(executionId),
                        entry.nextFireAt(), instanceId, leaseUntil, attempt, 0,
                        entry.registration().job().shards(), entry.catchUpRemaining(), fireId);
                entries.put(id, new Entry(entry.registration(), entry.nextFireAt(), false,
                        instanceId, leaseUntil, executionId, 0, attempt,
                        entry.successfulRuns(), entry.failedRuns(), entry.catchUpRemaining(), fireId));
                claims.add(claim);
            }
        }
        return claims;
    }

    @Override
    public List<Claim> recoverExpired(Instant now, Duration leaseDuration, int limit) {
        return claim("expired", entry -> !entry.paused() && entry.owner() != null
                && entry.leaseUntil() != null && entry.leaseUntil().isBefore(now),
                now, leaseDuration, limit);
    }

    private List<Claim> claim(String ignored, java.util.function.Predicate<Entry> predicate,
                              Instant now, Duration leaseDuration, int limit) {
        ensureOpen();
        List<Claim> claims = new ArrayList<>();
        synchronized (entries) {
            List<Entry> candidates = entries.values().stream()
                    .filter(predicate)
                    .sorted(Comparator.comparingInt((Entry e) -> e.registration().job().priority()).reversed()
                            .thenComparing(Entry::nextFireAt))
                    .limit(limit)
                    .toList();
            for (Entry entry : candidates) {
                ScheduleId id = entry.registration().schedule().id();
                Instant leaseUntil = now.plus(leaseDuration);
                // Persist the attempt at claim time so a crash consumes it.
                int attempt = entry.failures() + 1;
                String executionId = UUID.randomUUID().toString();
                UUID fireId = entry.fireId() == null ? UUID.randomUUID() : entry.fireId();
                Claim claim = new Claim(
                        id, entry.registration().job().id(), UUID.fromString(executionId),
                        entry.nextFireAt(), instanceId, leaseUntil, attempt,
                        0, entry.registration().job().shards(), entry.catchUpRemaining(), fireId);
                entries.put(id, new Entry(entry.registration(), entry.nextFireAt(), entry.paused(),
                        instanceId, leaseUntil, executionId, 0, attempt,
                        entry.successfulRuns(), entry.failedRuns(), entry.catchUpRemaining(), fireId));
                claims.add(claim);
            }
        }
        return claims;
    }

    @Override
    public void complete(Claim claim, ExecutionResult result, Instant nextFireAt) {
        entries.computeIfPresent(claim.scheduleId(), (id, entry) -> {
            if (!claim.executionId().toString().equals(entry.activeExecutionId())) {
                return entry; // stale completion: fenced out
            }
            long successes = entry.successfulRuns() + (result.succeeded() ? 1 : 0);
            long failuresCount = entry.failedRuns() + (!result.succeeded() && !result.wasSkipped() ? 1 : 0);
            int completed = entry.completedShards() + 1;
            if (completed < Math.max(1, claim.shardTotal())) {
                return new Entry(entry.registration(), entry.nextFireAt(), entry.paused(),
                        entry.owner(), entry.leaseUntil(), entry.activeExecutionId(), completed,
                        entry.failures(), successes, failuresCount, entry.catchUpRemaining(), entry.fireId());
            }
            int failures = result.succeeded() ? 0
                    : (result.wasSkipped() ? Math.max(0, claim.attempt() - 1) : claim.attempt());
            dueIndex.schedule(id, nextFireAt);
            return new Entry(entry.registration(), nextFireAt, entry.paused(), null, null,
                    null, 0, failures, successes, failuresCount, claim.catchUpRemaining(),
                    result.clearsFireId() ? null : entry.fireId());
        });
    }

    @Override
    public void skipAll(Claim claim, Instant nextFireAt) {
        entries.computeIfPresent(claim.scheduleId(), (id, entry) -> {
            if (!claim.executionId().toString().equals(entry.activeExecutionId())) {
                return entry;
            }
            dueIndex.schedule(id, nextFireAt);
            return new Entry(entry.registration(), nextFireAt, entry.paused(),
                    null, null, null, 0, Math.max(0, entry.failures() - 1),
                    entry.successfulRuns(), entry.failedRuns(), 0, null);
        });
    }

    @Override
    public void release(Claim claim) {
        entries.computeIfPresent(claim.scheduleId(), (id, entry) -> {
            if (!claim.executionId().toString().equals(entry.activeExecutionId())) {
                return entry;
            }
            return new Entry(entry.registration(), entry.nextFireAt(), entry.paused(),
                    null, null, null, 0, Math.max(0, entry.failures() - 1),
                    entry.successfulRuns(), entry.failedRuns(), entry.catchUpRemaining(), entry.fireId());
        });
    }

    @Override
    public void heartbeat(Collection<Claim> claims, Instant leaseUntil) {
        synchronized (entries) {
            for (Claim claim : claims) {
                Entry entry = entries.get(claim.scheduleId());
                if (entry != null && claim.owner().equals(entry.owner())
                        && claim.executionId().toString().equals(entry.activeExecutionId())) {
                    entries.put(claim.scheduleId(), new Entry(entry.registration(), entry.nextFireAt(),
                            entry.paused(), entry.owner(), leaseUntil, entry.activeExecutionId(),
                            entry.completedShards(), entry.failures(), entry.successfulRuns(),
                            entry.failedRuns(), entry.catchUpRemaining(), entry.fireId()));
                }
            }
        }
    }

    @Override
    public ScheduleSnapshot state(ScheduleId id) {
        Entry entry = entries.get(id);
        if (entry == null) {
            throw HoraeException.notFound("unknown schedule: " + id);
        }
        return snapshot(entry);
    }

    @Override
    public List<ScheduleSnapshot> list() {
        return entries.values().stream().map(this::snapshot).toList();
    }

    private ScheduleSnapshot snapshot(Entry entry) {
        return new ScheduleSnapshot(
                entry.registration().schedule().id(),
                entry.registration().job().id(),
                entry.registration().job().id().tenant(),
                entry.nextFireAt(),
                entry.paused(),
                entry.owner(),
                entry.failures(),
                entry.successfulRuns(),
                entry.failedRuns());
    }

    @Override
    public void pause(ScheduleId id) {
        update(id, true);
    }

    @Override
    public void resume(ScheduleId id) {
        update(id, false);
    }

    private void update(ScheduleId id, boolean paused) {
        entries.computeIfPresent(id, (key, entry) -> new Entry(entry.registration(), entry.nextFireAt(),
                paused, entry.owner(), entry.leaseUntil(), entry.activeExecutionId(),
                entry.completedShards(), entry.failures(), entry.successfulRuns(),
                entry.failedRuns(), entry.catchUpRemaining(), entry.fireId()));
    }

    @Override
    public void triggerNow(ScheduleId id, Instant now) {
        entries.computeIfPresent(id, (key, entry) -> {
            dueIndex.schedule(id, now);
            return new Entry(entry.registration(), now, entry.paused(),
                    entry.owner(), entry.leaseUntil(), entry.activeExecutionId(),
                    entry.completedShards(), entry.failures(), entry.successfulRuns(),
                    entry.failedRuns(), entry.catchUpRemaining(), entry.fireId());
        });
    }

    @Override
    public void resetFailures(ScheduleId id, Instant nextFireAt) {
        entries.computeIfPresent(id, (key, entry) -> {
            dueIndex.schedule(id, nextFireAt);
            return new Entry(entry.registration(), nextFireAt,
                    entry.paused(), null, null, null, 0, 0, entry.successfulRuns(),
                    entry.failedRuns(), 0, entry.fireId());
        });
    }

    @Override
    public void releaseOwner(String owner) {
        synchronized (entries) {
            for (var iterator = entries.entrySet().iterator(); iterator.hasNext(); ) {
                var entry = iterator.next();
                Entry value = entry.getValue();
                if (owner.equals(value.owner())) {
                    entry.setValue(new Entry(value.registration(), value.nextFireAt(), value.paused(),
                            null, null, null, 0, value.failures(), value.successfulRuns(),
                            value.failedRuns(), value.catchUpRemaining(), value.fireId()));
                }
            }
        }
    }

    private void ensureOpen() {
        if (closed) {
            throw HoraeException.scheduling("job store is closed", null);
        }
    }

    @Override
    public void close() {
        closed = true;
    }
}
