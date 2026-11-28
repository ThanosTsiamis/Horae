package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Handle;
import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.JobListener;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.OverlapPolicy;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import io.github.thanostsiamis.horae.api.SchedulerState;
import io.github.thanostsiamis.horae.api.TenantScopedSchedule;
import io.github.thanostsiamis.horae.api.TraceContext;
import io.github.thanostsiamis.horae.api.cal.CalendarDefinition;
import io.github.thanostsiamis.horae.api.cal.CalendarStore;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.ExecutionResult;
import io.github.thanostsiamis.horae.api.spi.JobStore;
import io.github.thanostsiamis.horae.api.spi.Registration;
import io.github.thanostsiamis.horae.api.spi.TraceContextProvider;
import io.github.thanostsiamis.horae.api.failure.AttemptFailure;
import io.github.thanostsiamis.horae.api.failure.AttemptRecord;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.FailureClassifier;
import io.github.thanostsiamis.horae.api.failure.FailureDisposition;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.github.thanostsiamis.horae.api.failure.ReplayResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Timer;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.Observation;
import io.micrometer.observation.ObservationRegistry;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentMap;

/**
 * Embedded scheduler. A ticker claims a batch of due schedules and hands every
 * shard to a virtual thread; the store is never held while a job runs.
 *
 * <p>The same class runs on one node or on a hundred: coordination happens only
 * through the {@link JobStore} lease protocol.</p>
 */
public final class DefaultHorae implements Horae {

    private static final int MAX_CATCH_UP_SCAN = 10_000;
    private static final int DEFAULT_CATCH_UP_BUDGET = 10;

    private final JobStore store;
    private final Clock clock;
    private final ExecutorService executor;
    private final ScheduledExecutorService ticker;
    private final MeterRegistry meterRegistry;
    private final List<JobListener> listeners;
    private final Duration leaseDuration;
    private final Duration tickInterval;
    private final Duration misfireThreshold;
    private final int claimBatchSize;
    private final Semaphore globalConcurrency;
    private final AtomicInteger activeExecutions = new AtomicInteger();
    private final AtomicInteger purgeCounter = new AtomicInteger();
    private final AtomicInteger pendingExecutions = new AtomicInteger();
    private final ExecutionGate executionGate;
    private final int maxPendingExecutions;
    private final int maxClaimBatchSize;
    private final int partitions;
    private final TraceContextProvider traceContextProvider;
    private final ConcurrentHashMap<ScheduleId, TraceContext> scheduleTraces = new ConcurrentHashMap<>();
    private final AtomicInteger adaptiveLimit = new AtomicInteger();
    private final AtomicInteger partitionCursor = new AtomicInteger();
    private final ConcurrentHashMap<JobId, Semaphore> jobLocks = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ScheduleId, Registration> registrations = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<JobId, Meters> meters = new ConcurrentHashMap<>();
    private final Set<Claim> runningClaims = ConcurrentHashMap.newKeySet();
    private final ConcurrentMap<String, Thread> runningByExecution = new ConcurrentHashMap<>();
    private final ExecutorService listenerExecutor = Executors.newVirtualThreadPerTaskExecutor();
    /** FIFO admission keeps claim priority (highest first) when permits are scarce. */
    private final ExecutorService admissionExecutor =
            Executors.newSingleThreadExecutor(Thread.ofVirtual().factory());
    private final ObservationRegistry observationRegistry;
    private final FailureStore failureStore;
    private final CalendarStore calendarStore;
    private final FailureClassifier classifier;
    private final Duration dlqRetention;
    private final Duration shutdownTimeout;
    private volatile SchedulerState state = SchedulerState.NEW;

    private DefaultHorae(Builder builder) {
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
        this.store = builder.store;
        this.clock = builder.clock;
        this.executor = builder.executor;
        this.ticker = Executors.newScheduledThreadPool(2, Thread.ofVirtual().factory());
        this.meterRegistry = builder.meterRegistry;
        this.observationRegistry = builder.observationRegistry;
        this.failureStore = builder.failureStore;
        this.calendarStore = builder.calendarStore;
        this.classifier = builder.classifier;
        this.dlqRetention = builder.dlqRetention;
        this.shutdownTimeout = builder.shutdownTimeout;
        this.executionGate = builder.executionGate;
        this.maxPendingExecutions = builder.maxPendingExecutions;
        this.maxClaimBatchSize = builder.maxClaimBatchSize;
        this.partitions = builder.partitions;
        this.traceContextProvider = builder.traceContextProvider;
        this.adaptiveLimit.set(builder.claimBatchSize);
        this.listeners = List.copyOf(builder.listeners);
        this.leaseDuration = builder.leaseDuration;
        this.tickInterval = builder.tickInterval;
        this.misfireThreshold = builder.misfireThreshold;
        this.claimBatchSize = builder.claimBatchSize;
        this.globalConcurrency = new Semaphore(builder.maxConcurrentExecutions);
        this.meterRegistry.gauge("horae.active.executions", activeExecutions, AtomicInteger::get);
    }

    public static Builder builder() {
        return new Builder();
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
                calendarStore.find(name).ifPresent(definitions::add);
            }
            java.time.ZoneId zone = schedule instanceof io.github.thanostsiamis.horae.cron.Cron cron
                    ? cron.zone() : java.time.ZoneId.of("UTC");
            effectiveSchedule = new CalendarFilteredSchedule(effectiveSchedule, zone, definitions);
        }
        Instant now = clock.instant();
        Registration registration = new Registration(job, effectiveSchedule, misfirePolicy,
                effectiveSchedule.firstFireAt(now));
        boolean inserted = store.registerIfAbsent(registration);
        if (!inserted) {
            var existing = store.state(schedule.id());
            if (!existing.jobId().equals(job.id())) {
                throw HoraeException.alreadyExists("schedule id belongs to a different job: " + schedule.id());
            }
            // Another node declared the same definition; keep our local copy for execution.
        }
        registrations.put(effectiveSchedule.id(), registration);
        scheduleTraces.put(effectiveSchedule.id(), traceContextProvider.current());
        meters.computeIfAbsent(job.id(), key -> new Meters(meterRegistry, key));
        Schedule registeredSchedule = effectiveSchedule;
        notifyListeners(() -> listeners.forEach(listener -> listener.onRegistered(job, registeredSchedule)));
        return effectiveSchedule.id();
    }

    @Override
    public Handle handle(ScheduleId id) {
        if (!registrations.containsKey(id)) {
            // Ops-only pods may manage schedules they do not execute locally.
            try {
                store.state(id);
            } catch (HoraeException e) {
                throw HoraeException.notFound("unknown schedule: " + id);
            }
        }
        return new DefaultHandle(store, id, clock);
    }

    @Override
    public void start() {
        if (state == SchedulerState.NEW) {
            state = SchedulerState.STARTED;
            ticker.scheduleAtFixedRate(this::tickSafely, 0,
                    tickInterval.toMillis(), TimeUnit.MILLISECONDS);
            long heartbeatMillis = Math.max(100, leaseDuration.toMillis() / 3);
            ticker.scheduleAtFixedRate(this::heartbeatSafely, heartbeatMillis,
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
        return store.count();
    }

    @Override
    public io.github.thanostsiamis.horae.api.Page<ScheduleSnapshot> list(
            io.github.thanostsiamis.horae.api.PageRequest page) {
        return io.github.thanostsiamis.horae.api.Page.of(
                store.list(page.limit(), page.offset()), page.offset(), store.count());
    }

    @Override
    public void close() {
        if (state == SchedulerState.CLOSED) {
            return;
        }
        state = SchedulerState.CLOSED;
        ticker.shutdownNow();
        drainOnShutdown();
        // Make held work immediately claimable by another pod instead of waiting for lease expiry.
        store.releaseOwner(store.instanceId());
        executor.shutdown();
        listenerExecutor.shutdown();
        admissionExecutor.shutdown();
        store.close();
    }

    /** Wait for in-flight jobs up to the shutdown timeout, renewing leases while we wait. */
    private void drainOnShutdown() {
        long deadline = System.nanoTime() + shutdownTimeout.toNanos();
        long heartbeatEvery = Math.max(50, leaseDuration.toMillis() / 3);
        while (activeExecutions.get() > 0 && System.nanoTime() < deadline) {
            try {
                store.heartbeat(List.copyOf(runningClaims), clock.instant().plus(leaseDuration));
            } catch (RuntimeException ignored) {
                // Best effort: the lease will be released below.
            }
            try {
                Thread.sleep(heartbeatEvery);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        if (activeExecutions.get() > 0) {
            executor.shutdownNow();
            meterRegistry.counter("horae.shutdown.forced").increment();
        }
    }

    private void tickSafely() {
        if (state != SchedulerState.STARTED) {
            return;
        }
        try {
            Instant now = clock.instant();
            int limit = adaptiveLimit.get();
            int partition = Math.floorMod(partitionCursor.getAndIncrement(), partitions);
            List<Claim> claims = store.claimDue(now, leaseDuration, limit, partition);
            adaptClaimBatch(claims.size(), limit);
            for (Claim claim : claims) {
                dispatch(claim);
            }
            for (Claim claim : store.recoverExpired(now, leaseDuration, claimBatchSize)) {
                dispatch(claim);
            }
        } catch (RuntimeException e) {
            meterRegistry.counter("horae.tick.errors").increment();
        }
    }

    private void heartbeatSafely() {
        if (purgeCounter.incrementAndGet() % 100 == 0) {
            try {
                failureStore.purgeBefore(clock.instant().minus(dlqRetention), 1000);
            } catch (RuntimeException ignored) {
                // retention is best-effort and must never stop scheduling
            }
        }
        if (state != SchedulerState.CLOSED && !runningClaims.isEmpty()) {
            try {
                store.heartbeat(List.copyOf(runningClaims), clock.instant().plus(leaseDuration));
            } catch (RuntimeException ignored) {
                // A missed heartbeat is recoverable: the lease will expire and the work is re-claimed.
            }
        }
    }

    private void adaptClaimBatch(int claimed, int limit) {
        int next = limit;
        if (claimed >= limit && limit < maxClaimBatchSize) {
            next = Math.min(maxClaimBatchSize, limit + Math.max(1, limit / 4));
        } else if (claimed < limit / 2 && limit > claimBatchSize / 2) {
            next = Math.max(1, Math.max(claimBatchSize / 2, limit - Math.max(1, limit / 8)));
        }
        if (next != limit) {
            adaptiveLimit.compareAndSet(limit, next);
        }
        meterRegistry.summary("horae.claim.batch", "partition", "fleet").record(claimed);
    }

    private void dispatch(Claim raw) {
        Registration registration = registrations.get(raw.scheduleId());
        if (registration == null) {
            // Another node owns the definition: release the lease without consuming the fire time.
            store.release(raw);
            return;
        }
        UUID claimedExecution = raw.executionId();
        notifyListeners(() -> listeners.forEach(listener ->
                listener.onClaimed(raw.scheduleId(), claimedExecution)));
        JobDefinition job = registration.job();
        Schedule schedule = registration.schedule();
        MisfirePolicy policy = registration.misfirePolicy();
        Instant scheduledAt = raw.scheduledAt();
        Instant now = clock.instant();
        int catchUp = raw.catchUpRemaining();

        if (scheduledAt.isBefore(now.minus(misfireThreshold))) {
            Instant missedAt = scheduledAt;
            notifyListeners(() -> listeners.forEach(listener -> listener.onMisfire(raw.scheduleId(), missedAt, policy)));
            switch (policy) {
                case SKIP -> {
                    Instant next = advancePast(schedule, scheduledAt, now);
                    store.skipAll(raw, next);
                    metersFor(job).skipped.increment();
                    return;
                }
                case FIRE_ONCE_NOW -> {
                    scheduledAt = now;
                    catchUp = 0;
                }
                case CATCH_UP -> {
                    if (catchUp <= 0) {
                        scheduledAt = now;
                        catchUp = DEFAULT_CATCH_UP_BUDGET;
                    }
                }
            }
        }

        int shards = Math.max(1, job.shards());
        ShardAggregator aggregator = shards > 1 ? new ShardAggregator(shards) : null;
        for (int shard = 0; shard < shards; shard++) {
            Claim claim = shards == 1 ? raw : new Claim(
                    raw.scheduleId(), raw.jobId(), raw.executionId(), scheduledAt,
                    raw.owner(), raw.leaseUntil(), raw.attempt(), shard, shards, catchUp);
            String executionKey = raw.scheduleId() + "#" + shard;
            Thread previous = runningByExecution.get(executionKey);
            if (previous != null && previous.isAlive() && job.overlapPolicy() != OverlapPolicy.ALLOW) {
                if (job.overlapPolicy() == OverlapPolicy.FORBID) {
                    Instant missed = scheduledAt;
                    notifyListeners(() -> listeners.forEach(listener -> listener.onSkipped(raw.scheduleId(), missed)));
                    store.skipAll(claim, now.plus(tickInterval));
                    continue;
                }
                UUID cancelledId = claim.executionId();
                notifyListeners(() -> listeners.forEach(listener -> listener.onCancelled(cancelledId)));
                previous.interrupt();
            }
            execute(claim, registration, scheduledAt, catchUp, now,
                    scheduleTraces.getOrDefault(raw.scheduleId(), TraceContext.NONE), aggregator);
        }
    }

    private void execute(Claim claim, Registration registration, Instant scheduledAt,
                         int catchUp, Instant now, TraceContext trace, ShardAggregator aggregator) {
        JobDefinition job = registration.job();
        Semaphore perJob = jobLocks.computeIfAbsent(job.id(), key -> new Semaphore(job.maxConcurrency()));
        if (pendingExecutions.incrementAndGet() > maxPendingExecutions) {
            pendingExecutions.decrementAndGet();
            meterRegistry.counter("horae.backpressure.rejected",
                    "tenant", job.id().tenant()).increment();
            if (aggregator == null) {
                complete(claim, ExecutionResult.skipped(), clock.instant().plus(tickInterval), catchUp, job);
            } else {
                aggregator.complete(claim, ExecutionResult.skipped(),
                        clock.instant().plus(tickInterval), catchUp);
            }
            return;
        }
        runningClaims.add(claim);
        activeExecutions.incrementAndGet();
        admissionExecutor.submit(() -> {
            pendingExecutions.decrementAndGet();
            try {
                globalConcurrency.acquire();
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                if (aggregator == null) {
                    complete(claim, ExecutionResult.skipped(), clock.instant().plus(tickInterval), catchUp, job);
                } else {
                    aggregator.complete(claim, ExecutionResult.skipped(),
                            clock.instant().plus(tickInterval), catchUp);
                }
                return;
            }
            try {
            executor.submit(() -> {
            boolean globalPermit = true;
            boolean jobPermit = false;
            long startedNanos = System.nanoTime();
            String idempotencyKey = job.id() + ":" + scheduledAt.toEpochMilli()
                    + ":" + claim.shardIndex() + ":" + claim.attempt();
            JobExecutionContext context = new JobExecutionContext(
                    job.id(), registration.schedule().id(), claim.executionId(), idempotencyKey,
                    scheduledAt, clock.instant(), job.data(), claim.attempt(),
                    job.retryPolicy().maxAttempts(), claim.shardIndex(), claim.shardTotal(), trace);
            Observation observation = Observation.createNotStarted("horae.job", observationRegistry)
                    .lowCardinalityKeyValue("job", job.id().toString())
                    .lowCardinalityKeyValue("tenant", job.id().tenant())
                    .lowCardinalityKeyValue("schedule", registration.schedule().id().value())
                    .highCardinalityKeyValue("executionId", claim.executionId().toString())
                    .highCardinalityKeyValue("traceId", trace.valid() ? trace.traceId() : "");
            observation.start();
            ExecutionResult result;
            Throwable taskFailure = null;
            boolean gateDenied = false;
            try {
                String executionKey = claim.scheduleId() + "#" + claim.shardIndex();
                runningByExecution.put(executionKey, Thread.currentThread());
                perJob.acquire();
                jobPermit = true;
                if (!executionGate.tryAcquire(job.id().tenant())) {
                    gateDenied = true;
                    result = ExecutionResult.skipped();
                    meterRegistry.counter("horae.quota.denied",
                            "tenant", job.id().tenant()).increment();
                } else {
                    notifyListeners(() -> listeners.forEach(listener -> listener.onStarted(context)));
                    runWithTimeout(job, context);
                    result = ExecutionResult.success();
                    Duration succeededIn = elapsed(startedNanos);
                    notifyListeners(() -> listeners.forEach(listener -> listener.onSucceeded(context, succeededIn)));
                }
            } catch (Throwable failure) {
                taskFailure = failure;
                result = ExecutionResult.failure(describe(failure));
                Duration failedIn = elapsed(startedNanos);
                notifyListeners(() -> listeners.forEach(listener -> listener.onFailed(context, failure, failedIn)));
            } finally {
                if (jobPermit) {
                    perJob.release();
                }
                if (globalPermit) {
                    globalConcurrency.release();
                }
                observation.stop();
                activeExecutions.decrementAndGet();
                runningClaims.remove(claim);
                String executionKey = claim.scheduleId() + "#" + claim.shardIndex();
                runningByExecution.remove(executionKey, Thread.currentThread());
            }

            Meters meters = metersFor(job);
            Duration duration = elapsed(startedNanos);
            if (result.succeeded()) {
                meters.success.record(duration);
            } else if (!result.wasSkipped()) {
                meters.failure.record(duration);
            }

            Instant next;
            int nextCatchUp = catchUp;
            if (result.wasSkipped()) {
                next = clock.instant().plus(Duration.ofMillis(Math.max(100, tickInterval.toMillis() * 2)));
            } else if (!result.succeeded()) {
                Throwable cause = taskFailure == null
                        ? new IllegalStateException(result.error()) : taskFailure;
                AttemptFailure attemptFailure = AttemptFailure.of(cause, clock.instant(), duration, claim.attempt());
                try {
                    failureStore.record(new AttemptRecord(claim.executionId().toString(), job.id(),
                            claim.scheduleId(), context.idempotencyKey(), claim.attempt(),
                            context.startedAt(), clock.instant(), false, result.error(), trace.traceId()));
                } catch (RuntimeException e) {
                    meterRegistry.counter("horae.failure.record.errors").increment();
                }
                FailureClassifier effective = classifier != null
                        ? classifier : FailureClassifier.of(job.retryPolicy());
                FailureDisposition disposition = effective.classify(context, attemptFailure);
                if (disposition instanceof FailureDisposition.FailFast failFast) {
                    deadLetter(job, claim, context, result.error(), failFast.reasonCode());
                    next = parkForever();
                } else if (disposition instanceof FailureDisposition.DeadLetter deadLetter) {
                    deadLetter(job, claim, context, result.error(), deadLetter.reasonCode());
                    next = parkForever();
                } else if (disposition instanceof FailureDisposition.Retry retryDisposition) {
                    next = retryDisposition.notBefore();
                    meters.retries.increment();
                } else {
                    next = advancePast(registration.schedule(), scheduledAt, clock.instant());
                }
            } else {
                try {
                    failureStore.record(new AttemptRecord(claim.executionId().toString(), job.id(),
                            claim.scheduleId(), context.idempotencyKey(), claim.attempt(),
                            context.startedAt(), clock.instant(), true, null, trace.traceId()));
                } catch (RuntimeException e) {
                    meterRegistry.counter("horae.failure.record.errors").increment();
                }
                if (registration.misfirePolicy() == MisfirePolicy.CATCH_UP && catchUp > 0) {
                    Optional<Instant> candidate = registration.schedule().nextAfter(scheduledAt);
                    next = candidate.orElseGet(() -> clock.instant().plus(leaseDuration));
                    nextCatchUp = catchUp - 1;
                } else {
                    next = advancePast(registration.schedule(), scheduledAt, clock.instant());
                }
            }
            if (aggregator == null) {
                complete(claim, result, next, nextCatchUp, job);
            } else {
                aggregator.complete(claim, result, next, nextCatchUp);
            }
            });
            } catch (java.util.concurrent.RejectedExecutionException e) {
                globalConcurrency.release();
                runningClaims.remove(claim);
                activeExecutions.decrementAndGet();
                store.complete(claim, ExecutionResult.skipped(), clock.instant().plus(tickInterval));
            }
        });
    }

    /**
     * Aggregates shard outcomes into one deterministic terminal completion.
     * Any failed shard wins; its backoff becomes the schedule's next fire time.
     */
    private final class ShardAggregator {
        private final java.util.concurrent.atomic.AtomicInteger remaining;
        private final java.util.concurrent.atomic.AtomicBoolean failed =
                new java.util.concurrent.atomic.AtomicBoolean(false);
        private final java.util.concurrent.atomic.AtomicReference<String> error =
                new java.util.concurrent.atomic.AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicReference<Instant> nextFireAt =
                new java.util.concurrent.atomic.AtomicReference<>();
        private final java.util.concurrent.atomic.AtomicInteger catchUpRemaining =
                new java.util.concurrent.atomic.AtomicInteger();

        private ShardAggregator(int shards) {
            this.remaining = new java.util.concurrent.atomic.AtomicInteger(shards);
        }

        private void complete(Claim claim, ExecutionResult result, Instant next, int catchUp) {
            if (!result.succeeded() && !result.wasSkipped()) {
                failed.set(true);
                error.compareAndSet(null, result.error());
                nextFireAt.set(next);
            } else {
                nextFireAt.compareAndSet(null, next);
            }
            catchUpRemaining.set(catchUp);
            if (remaining.decrementAndGet() == 0) {
                ExecutionResult aggregate = failed.get()
                        ? ExecutionResult.failure(error.get()) : ExecutionResult.success();
                Claim terminal = new Claim(claim.scheduleId(), claim.jobId(), claim.executionId(),
                        claim.scheduledAt(), claim.owner(), claim.leaseUntil(), claim.attempt(),
                        0, 1, catchUpRemaining.get());
                store.complete(terminal, aggregate, nextFireAt.get());
            }
        }
    }

    private void deadLetter(JobDefinition job, Claim claim, JobExecutionContext context,
                            String error, String reasonCode) {
        Instant now = clock.instant();
        String deadId = UUID.randomUUID().toString();
        failureStore.deadLetter(new DeadLetterEntry(deadId, job.id(), claim.scheduleId(),
                context.idempotencyKey(), error, claim.attempt(), reasonCode, now,
                now.plus(dlqRetention), context.trace().traceId()));
        meterRegistry.counter("horae.deadletters", "reason", reasonCode,
                "tenant", job.id().tenant()).increment();
    }

    private Instant parkForever() {
        return clock.instant().plus(Duration.ofDays(365L * 20));
    }

    @Override
    public ReplayResult replay(String deadId, Instant notBefore) {
        Optional<DeadLetterEntry> entry = failureStore.findDead(deadId);
        if (entry.isEmpty()) {
            return ReplayResult.rejected(deadId, "unknown dead letter");
        }
        DeadLetterEntry dead = entry.get();
        Instant when = notBefore == null ? clock.instant() : notBefore;
        try {
            store.state(dead.scheduleId());
        } catch (HoraeException e) {
            return ReplayResult.rejected(deadId, "schedule no longer registered");
        }
        store.resetFailures(dead.scheduleId(), when);
        failureStore.resetHistory(dead.scheduleId());
        failureStore.removeDead(deadId);
        meterRegistry.counter("horae.replay.total", "tenant", dead.jobId().tenant()).increment();
        return ReplayResult.accepted(deadId, when);
    }

    /** Listeners never block a job or hold its lease: failures are counted, not propagated. */
    private void notifyListeners(Runnable notification) {
        try {
            listenerExecutor.submit(() -> {
                try {
                    notification.run();
                } catch (Throwable failure) {
                    meterRegistry.counter("horae.listener.errors").increment();
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException ignored) {
            // Shutdown in progress: listeners are best-effort and must never abort a job.
            meterRegistry.counter("horae.listener.errors").increment();
        }
    }

    private void runWithTimeout(JobDefinition job, JobExecutionContext context) throws Exception {
        Duration timeout = job.timeout();
        if (timeout == null) {
            job.task().execute(context);
            return;
        }
        Thread worker = Thread.currentThread();
        ScheduledFuture<?> watchdog = ticker.schedule(worker::interrupt,
                timeout.toMillis(), TimeUnit.MILLISECONDS);
        try {
            job.task().execute(context);
        } finally {
            watchdog.cancel(false);
        }
    }

    private void complete(Claim claim, ExecutionResult result, Instant nextFireAt,
                          int catchUp, JobDefinition job) {
        Claim updated = new Claim(claim.scheduleId(), claim.jobId(), claim.executionId(),
                claim.scheduledAt(), claim.owner(), claim.leaseUntil(), claim.attempt(),
                claim.shardIndex(), claim.shardTotal(), catchUp);
        store.complete(updated, result, nextFireAt);
    }

    /** Advance a schedule until the next fire time is in the future, with a hard scan cap. */
    private Instant advancePast(Schedule schedule, Instant from, Instant now) {
        Instant cursor = from;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
        for (int i = 0; i < MAX_CATCH_UP_SCAN; i++) {
            if (System.nanoTime() > deadline) {
                meterRegistry.counter("horae.catchup.budget.exceeded").increment();
                return now.plus(tickInterval);
            }
            Optional<Instant> next = schedule.nextAfter(cursor);
            if (next.isEmpty()) {
                return now.plus(Duration.ofDays(365L * 20));
            }
            cursor = next.get();
            if (!cursor.isBefore(now)) {
                return cursor;
            }
        }
        return now.plus(tickInterval);
    }

    private static Duration elapsed(long startedNanos) {
        return Duration.ofNanos(System.nanoTime() - startedNanos);
    }

    private static String describe(Throwable failure) {
        String message = failure.getMessage();
        return failure.getClass().getName() + (message == null ? "" : ": " + message);
    }

    private Meters metersFor(JobDefinition job) {
        return meters.computeIfAbsent(job.id(), key -> new Meters(meterRegistry, key));
    }

    private record Meters(Counter skipped, Counter retries, Timer success, Timer failure) {
        Meters(MeterRegistry registry, JobId jobId) {
            this(registry.counter("horae.executions.skipped", "tenant", jobId.tenant()),
                    registry.counter("horae.executions.retries", "tenant", jobId.tenant()),
                    registry.timer("horae.execution.duration", "tenant", jobId.tenant(), "outcome", "success"),
                    registry.timer("horae.execution.duration", "tenant", jobId.tenant(), "outcome", "failure"));
        }
    }

    /** Builder for a scheduler node. */
    public static final class Builder {
        private JobStore store = new InMemoryJobStore();
        private Clock clock = Clock.systemUTC();
        private ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        private MeterRegistry meterRegistry = new SimpleMeterRegistry();
        private ObservationRegistry observationRegistry = ObservationRegistry.NOOP;
        private FailureStore failureStore = new InMemoryFailureStore();
        private CalendarStore calendarStore = new InMemoryCalendarStore();
        private FailureClassifier classifier;
        private Duration dlqRetention = Duration.ofDays(7);
        private Duration shutdownTimeout = Duration.ofSeconds(30);
        private ExecutionGate executionGate = tenant -> true;
        private int maxPendingExecutions = 100_000;
        private int maxClaimBatchSize = 4096;
        private int partitions = 16;
        private TraceContextProvider traceContextProvider = TraceContextProvider.none();
        private final List<JobListener> listeners = new ArrayList<>();
        private Duration leaseDuration = Duration.ofSeconds(30);
        private Duration tickInterval = Duration.ofMillis(100);
        private Duration misfireThreshold = Duration.ofSeconds(1);
        private int claimBatchSize = 256;
        private int maxConcurrentExecutions = 10_000;

        public Builder store(JobStore store) {
            this.store = store;
            return this;
        }

        public Builder clock(Clock clock) {
            this.clock = clock;
            return this;
        }

        public Builder executor(ExecutorService executor) {
            this.executor = executor;
            return this;
        }

        public Builder meterRegistry(MeterRegistry meterRegistry) {
            this.meterRegistry = meterRegistry;
            return this;
        }

        public Builder observations(ObservationRegistry observationRegistry) {
            this.observationRegistry = observationRegistry;
            return this;
        }

        public Builder calendarStore(CalendarStore calendarStore) {
            this.calendarStore = calendarStore;
            return this;
        }

        public Builder failureStore(FailureStore failureStore) {
            this.failureStore = failureStore;
            return this;
        }

        public Builder classifier(FailureClassifier classifier) {
            this.classifier = classifier;
            return this;
        }

        public Builder dlqRetention(Duration dlqRetention) {
            this.dlqRetention = dlqRetention;
            return this;
        }

        public Builder executionGate(ExecutionGate executionGate) {
            this.executionGate = executionGate;
            return this;
        }

        public Builder traceContextProvider(TraceContextProvider traceContextProvider) {
            this.traceContextProvider = traceContextProvider;
            return this;
        }

        public Builder maxClaimBatchSize(int maxClaimBatchSize) {
            this.maxClaimBatchSize = maxClaimBatchSize;
            return this;
        }

        public Builder partitions(int partitions) {
            this.partitions = partitions;
            return this;
        }

        public Builder maxPendingExecutions(int maxPendingExecutions) {
            this.maxPendingExecutions = maxPendingExecutions;
            return this;
        }

        public Builder shutdownTimeout(Duration shutdownTimeout) {
            this.shutdownTimeout = shutdownTimeout;
            return this;
        }

        public Builder listener(JobListener listener) {
            this.listeners.add(listener);
            return this;
        }

        public Builder listeners(Collection<JobListener> listeners) {
            this.listeners.addAll(listeners);
            return this;
        }

        public Builder leaseDuration(Duration leaseDuration) {
            this.leaseDuration = leaseDuration;
            return this;
        }

        public Builder tickInterval(Duration tickInterval) {
            this.tickInterval = tickInterval;
            return this;
        }

        public Builder misfireThreshold(Duration misfireThreshold) {
            this.misfireThreshold = misfireThreshold;
            return this;
        }

        public Builder claimBatchSize(int claimBatchSize) {
            this.claimBatchSize = claimBatchSize;
            return this;
        }

        public Builder maxConcurrentExecutions(int maxConcurrentExecutions) {
            this.maxConcurrentExecutions = maxConcurrentExecutions;
            return this;
        }

        public DefaultHorae build() {
            return new DefaultHorae(this);
        }
    }
}
