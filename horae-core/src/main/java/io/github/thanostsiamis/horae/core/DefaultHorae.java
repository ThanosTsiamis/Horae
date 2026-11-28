package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Handle;
import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import io.github.thanostsiamis.horae.api.SchedulerState;
import io.github.thanostsiamis.horae.api.TenantScopedSchedule;
import io.github.thanostsiamis.horae.api.cal.CalendarDefinition;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.JobStore;
import io.github.thanostsiamis.horae.api.spi.Registration;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.ReplayResult;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Embedded scheduler. A ticker claims a batch of due schedules and hands every
 * shard to a virtual thread; the store is never held while a job runs.
 *
 * <p>The same class runs on one node or on a hundred: coordination happens only
 * through the {@link JobStore} lease protocol.</p>
 */
public final class DefaultHorae implements Horae {

    private final SchedulerContext ctx;
    private final JobExecutor jobExecutor;
    private final int maxClaimBatchSize;
    private final int partitions;
    private final Duration shutdownTimeout;
    private final AtomicInteger adaptiveLimit = new AtomicInteger();
    private final AtomicInteger partitionCursor = new AtomicInteger();
    private volatile SchedulerState state = SchedulerState.NEW;

    DefaultHorae(DefaultHoraeBuilder builder) {
        if (builder.store == null || builder.clock == null || builder.executor == null
                || builder.meterRegistry == null || builder.observationRegistry == null
                || builder.failureStore == null) {
            throw HoraeException.invalidArgument("store, clock, executor, failure store and registries are required");
        }
        if (builder.tickInterval.isZero() || builder.tickInterval.isNegative()
                || builder.tickInterval.toMillis() < 1) {
            throw HoraeException.invalidArgument("tickInterval must be at least 1ms");
        }
        if (builder.leaseDuration.isZero() || builder.leaseDuration.isNegative()
                || builder.leaseDuration.compareTo(builder.tickInterval) < 0) {
            throw HoraeException.invalidArgument("leaseDuration must be positive and at least tickInterval");
        }
        if (builder.shutdownTimeout.isNegative()) {
            throw HoraeException.invalidArgument("shutdownTimeout must not be negative");
        }
        if (builder.misfireThreshold.isNegative()) {
            throw HoraeException.invalidArgument("misfireThreshold must not be negative");
        }
        if (builder.claimBatchSize < 1 || builder.claimBatchSize > 100_000) {
            throw HoraeException.invalidArgument("claimBatchSize must be between 1 and 100000");
        }
        if (builder.maxConcurrentExecutions < 1 || builder.maxConcurrentExecutions > 1_000_000) {
            throw HoraeException.invalidArgument("maxConcurrentExecutions must be between 1 and 1000000");
        }
        if (builder.maxPendingExecutions < 1 || builder.maxPendingExecutions > 1_000_000) {
            throw HoraeException.invalidArgument("maxPendingExecutions must be between 1 and 1000000");
        }
        if (builder.maxClaimBatchSize < builder.claimBatchSize || builder.maxClaimBatchSize > 100_000) {
            throw HoraeException.invalidArgument("maxClaimBatchSize must be >= claimBatchSize and <= 100000");
        }
        if (builder.partitions < 1 || builder.partitions > 1024) {
            throw HoraeException.invalidArgument("partitions must be between 1 and 1024");
        }
        if (builder.traceContextProvider == null) {
            throw HoraeException.invalidArgument("traceContextProvider is required");
        }
        if (builder.executionGate == null) {
            throw HoraeException.invalidArgument("executionGate is required");
        }
        if (builder.listeners.contains(null)) {
            throw HoraeException.invalidArgument("listeners must not contain null");
        }
        this.shutdownTimeout = builder.shutdownTimeout;
        this.maxClaimBatchSize = builder.maxClaimBatchSize;
        this.partitions = builder.partitions;
        this.ctx = new SchedulerContext(builder.store, builder.clock, builder.executor,
                builder.meterRegistry, builder.observationRegistry, builder.listeners,
                builder.leaseDuration, builder.tickInterval, builder.misfireThreshold,
                builder.claimBatchSize, builder.calendarStore, builder.failureStore,
                builder.classifier, builder.dlqRetention, builder.executionGate,
                builder.traceContextProvider);
        this.jobExecutor = new JobExecutor(ctx, builder.maxPendingExecutions,
                builder.maxConcurrentExecutions, () -> state != SchedulerState.CLOSED);
        adaptiveLimit.set(builder.claimBatchSize);
    }

    public static DefaultHoraeBuilder builder() {
        return new DefaultHoraeBuilder();
    }

    @Override
    public ScheduleId schedule(JobDefinition job, Schedule schedule, MisfirePolicy misfirePolicy) {
        if (state == SchedulerState.CLOSED) {
            throw HoraeException.scheduling("scheduler is closed", null);
        }
        Objects.requireNonNull(job, "job");
        Objects.requireNonNull(schedule, "schedule");
        Objects.requireNonNull(misfirePolicy, "misfirePolicy");
        Schedule effectiveSchedule = job.id().hasTenant() && !(schedule instanceof TenantScopedSchedule)
                ? new TenantScopedSchedule(schedule, job.id().tenant()) : schedule;
        if (!job.calendarNames().isEmpty()) {
            java.util.List<CalendarDefinition> definitions = new java.util.ArrayList<>();
            for (String name : job.calendarNames()) {
                ctx.calendarStore.find(name).ifPresent(definitions::add);
            }
            java.time.ZoneId zone = schedule instanceof io.github.thanostsiamis.horae.cron.Cron cron
                    ? cron.zone() : java.time.ZoneId.of("UTC");
            effectiveSchedule = new CalendarFilteredSchedule(effectiveSchedule, zone, definitions);
        }
        Instant now = ctx.clock.instant();
        Registration registration = new Registration(job, effectiveSchedule, misfirePolicy,
                effectiveSchedule.firstFireAt(now));
        boolean inserted = ctx.store.registerIfAbsent(registration);
        if (!inserted) {
            var existing = ctx.store.state(schedule.id());
            if (!existing.jobId().equals(job.id())) {
                throw HoraeException.alreadyExists("schedule id belongs to a different job: " + schedule.id());
            }
            // Another node declared the same definition; keep our local copy for execution.
        }
        ctx.registrations.put(effectiveSchedule.id(), registration);
        ctx.scheduleTraces.put(effectiveSchedule.id(), ctx.traceContextProvider.current());
        ctx.meters.computeIfAbsent(job.id(), key -> new Meters(ctx.meterRegistry, key));
        Schedule registeredSchedule = effectiveSchedule;
        jobExecutor.notifyListeners(() -> ctx.listeners.forEach(listener -> listener.onRegistered(job, registeredSchedule)));
        return effectiveSchedule.id();
    }

    @Override
    public Handle handle(ScheduleId id) {
        if (!ctx.registrations.containsKey(id)) {
            // Ops-only pods may manage schedules they do not execute locally.
            try {
                ctx.store.state(id);
            } catch (HoraeException e) {
                throw HoraeException.notFound("unknown schedule: " + id);
            }
        }
        return new DefaultHandle(ctx.store, id, ctx.clock);
    }

    @Override
    public void start() {
        if (state == SchedulerState.NEW) {
            state = SchedulerState.STARTED;
            ctx.ticker.scheduleAtFixedRate(this::tickSafely, 0,
                    ctx.tickInterval.toMillis(), TimeUnit.MILLISECONDS);
            long heartbeatMillis = Math.max(100, ctx.leaseDuration.toMillis() / 3);
            ctx.ticker.scheduleAtFixedRate(jobExecutor::heartbeat, heartbeatMillis,
                    heartbeatMillis, TimeUnit.MILLISECONDS);
        }
    }

    @Override
    public void pause() {
        if (state != SchedulerState.CLOSED) {
            state = SchedulerState.PAUSED;
        }
    }

    @Override
    public void resume() {
        if (state == SchedulerState.PAUSED) {
            state = SchedulerState.STARTED;
        }
    }

    @Override
    public SchedulerState state() {
        return state;
    }

    @Override
    public long count() {
        return ctx.store.count();
    }

    @Override
    public io.github.thanostsiamis.horae.api.Page<ScheduleSnapshot> list(
            io.github.thanostsiamis.horae.api.PageRequest page) {
        return io.github.thanostsiamis.horae.api.Page.of(
                ctx.store.list(page.limit(), page.offset()), page.offset(), ctx.store.count());
    }

    @Override
    public void close() {
        if (state == SchedulerState.CLOSED) {
            return;
        }
        state = SchedulerState.CLOSED;
        ctx.ticker.shutdownNow();
        jobExecutor.drainOnShutdown(shutdownTimeout);
        // Make held work immediately claimable by another pod instead of waiting for lease expiry.
        ctx.store.releaseOwner(ctx.store.instanceId());
        ctx.executor.shutdown();
        jobExecutor.shutdown();
        ctx.store.close();
    }

    private void tickSafely() {
        if (state != SchedulerState.STARTED) {
            return;
        }
        try {
            Instant now = ctx.clock.instant();
            int limit = adaptiveLimit.get();
            int partition = Math.floorMod(partitionCursor.getAndIncrement(), partitions);
            List<Claim> claims = ctx.store.claimDue(now, ctx.leaseDuration, limit, partition);
            adaptClaimBatch(claims.size(), limit);
            for (Claim claim : claims) {
                jobExecutor.dispatch(claim);
            }
            for (Claim claim : ctx.store.recoverExpired(now, ctx.leaseDuration, ctx.claimBatchSize)) {
                jobExecutor.dispatch(claim);
            }
        } catch (RuntimeException e) {
            ctx.meterRegistry.counter("horae.tick.errors").increment();
        }
    }

    private void adaptClaimBatch(int claimed, int limit) {
        int next = limit;
        if (claimed >= limit && limit < maxClaimBatchSize) {
            next = Math.min(maxClaimBatchSize, limit + Math.max(1, limit / 4));
        } else if (claimed < limit / 2 && limit > ctx.claimBatchSize / 2) {
            next = Math.max(1, Math.max(ctx.claimBatchSize / 2, limit - Math.max(1, limit / 8)));
        }
        if (next != limit) {
            adaptiveLimit.compareAndSet(limit, next);
        }
        ctx.meterRegistry.summary("horae.claim.batch", "partition", "fleet").record(claimed);
    }

    @Override
    public ReplayResult replay(String deadId, Instant notBefore) {
        Optional<DeadLetterEntry> entry = ctx.failureStore.findDead(deadId);
        if (entry.isEmpty()) {
            return ReplayResult.rejected(deadId, "unknown dead letter");
        }
        DeadLetterEntry dead = entry.get();
        Instant when = notBefore == null ? ctx.clock.instant() : notBefore;
        try {
            ctx.store.state(dead.scheduleId());
        } catch (HoraeException e) {
            return ReplayResult.rejected(deadId, "schedule no longer registered");
        }
        ctx.store.resetFailures(dead.scheduleId(), when);
        ctx.failureStore.resetHistory(dead.scheduleId());
        ctx.failureStore.removeDead(deadId);
        ctx.meterRegistry.counter("horae.replay.total", "tenant", dead.jobId().tenant()).increment();
        return ReplayResult.accepted(deadId, when);
    }
}
