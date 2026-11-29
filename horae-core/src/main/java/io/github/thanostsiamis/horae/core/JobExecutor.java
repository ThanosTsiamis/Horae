package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.OverlapPolicy;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.TraceContext;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.ExecutionResult;
import io.github.thanostsiamis.horae.api.spi.Registration;
import io.github.thanostsiamis.horae.api.failure.AttemptFailure;
import io.github.thanostsiamis.horae.api.failure.AttemptRecord;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.FailureClassifier;
import io.github.thanostsiamis.horae.api.failure.FailureDisposition;
import io.micrometer.observation.Observation;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.ConcurrentMap;

import java.util.function.BooleanSupplier;
/**
 * Owns claim dispatch and execution: admission, concurrency gates, retries, misfires,
 * overlap handling, heartbeats and fenced completion. Separated from the facade so
 * each class stays under the enforced file-length limit.
 */
final class JobExecutor {
    private static final int DEFAULT_CATCH_UP_BUDGET = 10;
    private static final int MAX_CATCH_UP_SCAN = 10_000;

    private final SchedulerContext ctx;
    private final BooleanSupplier running;
    private final Semaphore globalConcurrency;
    private final AtomicInteger activeExecutions = new AtomicInteger();
    private final AtomicInteger purgeCounter = new AtomicInteger();
    private final AtomicInteger pendingExecutions = new AtomicInteger();
    private final int maxPendingExecutions;
    private final ConcurrentHashMap<JobId, Semaphore> jobLocks = new ConcurrentHashMap<>();
    private final Set<Claim> runningClaims = ConcurrentHashMap.newKeySet();
    private final ConcurrentMap<String, Thread> runningByExecution = new ConcurrentHashMap<>();
    private final ExecutorService listenerExecutor = Executors.newVirtualThreadPerTaskExecutor();
    private final ExecutorService admissionExecutor =
            Executors.newSingleThreadExecutor(Thread.ofVirtual().factory());

    JobExecutor(SchedulerContext ctx, int maxPendingExecutions, int maxConcurrentExecutions,
                 BooleanSupplier running) {
        this.ctx = ctx;
        this.running = running;
        this.maxPendingExecutions = maxPendingExecutions;
        this.globalConcurrency = new Semaphore(maxConcurrentExecutions);
        ctx.meterRegistry.gauge("horae.active.executions", activeExecutions, AtomicInteger::get);
    }

    void shutdown() {
        listenerExecutor.shutdown();
        admissionExecutor.shutdown();
    }

    void heartbeat() {
        if (purgeCounter.incrementAndGet() % 100 == 0) {
            try {
                ctx.failureStore.purgeBefore(ctx.clock.instant().minus(ctx.dlqRetention), 1000);
            } catch (RuntimeException ignored) {
                // retention is best-effort and must never stop scheduling
            }
        }
        if (running.getAsBoolean() && !runningClaims.isEmpty()) {
            try {
                ctx.store.heartbeat(List.copyOf(runningClaims), ctx.clock.instant().plus(ctx.leaseDuration));
            } catch (RuntimeException ignored) {
                // A missed heartbeat is recoverable: the lease will expire and the work is re-claimed.
            }
        }
    }

    /** Wait for in-flight jobs up to the shutdown timeout, renewing leases while we wait. */
    void drainOnShutdown(Duration shutdownTimeout) {
        long deadline = System.nanoTime() + shutdownTimeout.toNanos();
        long heartbeatEvery = Math.max(50, ctx.leaseDuration.toMillis() / 3);
        while (activeExecutions.get() > 0 && System.nanoTime() < deadline) {
            try {
                ctx.store.heartbeat(List.copyOf(runningClaims), ctx.clock.instant().plus(ctx.leaseDuration));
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
            ctx.executor.shutdownNow();
            ctx.meterRegistry.counter("horae.shutdown.forced").increment();
        }
    }

    void dispatch(Claim raw) {
        Registration registration = ctx.registrations.get(raw.scheduleId());
        if (registration == null) {
            // Another node owns the definition: release the lease without consuming the fire time.
            ctx.store.release(raw);
            return;
        }
        UUID claimedExecution = raw.executionId();
        notifyListeners(() -> ctx.listeners.forEach(listener ->
                listener.onClaimed(raw.scheduleId(), claimedExecution)));
        JobDefinition job = registration.job();
        Schedule schedule = registration.schedule();
        MisfirePolicy policy = registration.misfirePolicy();
        Instant scheduledAt = raw.scheduledAt();
        Instant now = ctx.clock.instant();
        int catchUp = raw.catchUpRemaining();

        if (scheduledAt.isBefore(now.minus(ctx.misfireThreshold))) {
            Instant missedAt = scheduledAt;
            notifyListeners(() -> ctx.listeners.forEach(listener -> listener.onMisfire(raw.scheduleId(), missedAt, policy)));
            switch (policy) {
                case SKIP -> {
                    Instant next = advancePast(schedule, scheduledAt, now);
                    ctx.store.skipAll(raw, next);
                    metersFor(job).skipped().increment();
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
                    raw.owner(), raw.leaseUntil(), raw.attempt(), shard, shards, catchUp,
                    raw.fireId());
            String executionKey = raw.scheduleId() + "#" + shard;
            Thread previous = runningByExecution.get(executionKey);
            if (previous != null && previous.isAlive() && job.overlapPolicy() != OverlapPolicy.ALLOW) {
                if (job.overlapPolicy() == OverlapPolicy.FORBID) {
                    Instant missed = scheduledAt;
                    notifyListeners(() -> ctx.listeners.forEach(listener -> listener.onSkipped(raw.scheduleId(), missed)));
                    ctx.store.skipAll(claim, now.plus(ctx.tickInterval));
                    continue;
                }
                UUID cancelledId = claim.executionId();
                notifyListeners(() -> ctx.listeners.forEach(listener -> listener.onCancelled(cancelledId)));
                previous.interrupt();
            }
            execute(claim, registration, scheduledAt, catchUp, now,
                    ctx.scheduleTraces.getOrDefault(raw.scheduleId(), TraceContext.NONE), aggregator);
        }
    }

    private void execute(Claim claim, Registration registration, Instant scheduledAt,
                         int catchUp, Instant now, TraceContext trace, ShardAggregator aggregator) {
        JobDefinition job = registration.job();
        Semaphore perJob = jobLocks.computeIfAbsent(job.id(), key -> new Semaphore(job.maxConcurrency()));
        if (pendingExecutions.incrementAndGet() > maxPendingExecutions) {
            pendingExecutions.decrementAndGet();
            ctx.meterRegistry.counter("horae.backpressure.rejected",
                    "tenant", job.id().tenant()).increment();
            if (aggregator == null) {
                complete(claim, ExecutionResult.skipped(), ctx.clock.instant().plus(ctx.tickInterval), catchUp, job);
            } else {
                aggregator.complete(claim, ExecutionResult.skipped(),
                        ctx.clock.instant().plus(ctx.tickInterval), catchUp);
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
                    complete(claim, ExecutionResult.skipped(), ctx.clock.instant().plus(ctx.tickInterval), catchUp, job);
                } else {
                    aggregator.complete(claim, ExecutionResult.skipped(),
                            ctx.clock.instant().plus(ctx.tickInterval), catchUp);
                }
                return;
            }
            try {
            ctx.executor.submit(() -> {
            boolean globalPermit = true;
            boolean jobPermit = false;
            long startedNanos = System.nanoTime();
            // Stable for the whole logical fire (retries and recovery reuse it); the attempt
            // remains a separate field so downstream dedupe can rely on this key.
            String idempotencyKey = job.id() + ":" + claim.fireId() + ":" + claim.shardIndex();
            JobExecutionContext context = new JobExecutionContext(
                    job.id(), registration.schedule().id(), claim.executionId(), idempotencyKey,
                    scheduledAt, ctx.clock.instant(), job.data(), claim.attempt(),
                    job.retryPolicy().maxAttempts(), claim.shardIndex(), claim.shardTotal(), trace);
            Observation observation = Observation.createNotStarted("horae.job", ctx.observationRegistry)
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
                if (!ctx.executionGate.tryAcquire(job.id().tenant())) {
                    gateDenied = true;
                    result = ExecutionResult.skipped();
                    ctx.meterRegistry.counter("horae.quota.denied",
                            "tenant", job.id().tenant()).increment();
                } else {
                    notifyListeners(() -> ctx.listeners.forEach(listener -> listener.onStarted(context)));
                    runWithTimeout(job, context);
                    result = ExecutionResult.success();
                    Duration succeededIn = elapsed(startedNanos);
                    notifyListeners(() -> ctx.listeners.forEach(listener -> listener.onSucceeded(context, succeededIn)));
                }
            } catch (Throwable failure) {
                taskFailure = failure;
                result = ExecutionResult.failure(describe(failure));
                Duration failedIn = elapsed(startedNanos);
                notifyListeners(() -> ctx.listeners.forEach(listener -> listener.onFailed(context, failure, failedIn)));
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
                meters.success().record(duration);
            } else if (!result.wasSkipped()) {
                meters.failure().record(duration);
            }

            Instant next;
            int nextCatchUp = catchUp;
            if (result.wasSkipped()) {
                next = ctx.clock.instant().plus(Duration.ofMillis(Math.max(100, ctx.tickInterval.toMillis() * 2)));
            } else if (!result.succeeded()) {
                Throwable cause = taskFailure == null
                        ? new IllegalStateException(result.error()) : taskFailure;
                AttemptFailure attemptFailure = AttemptFailure.of(cause, ctx.clock.instant(), duration, claim.attempt());
                try {
                    ctx.failureStore.record(new AttemptRecord(claim.executionId().toString(), job.id(),
                            claim.scheduleId(), context.idempotencyKey(), claim.attempt(),
                            context.startedAt(), ctx.clock.instant(), false, result.error(), trace.traceId()));
                } catch (RuntimeException e) {
                    ctx.meterRegistry.counter("horae.failure.record.errors").increment();
                }
                FailureClassifier effective = ctx.classifier != null
                        ? ctx.classifier : FailureClassifier.of(job.retryPolicy());
                FailureDisposition disposition = effective.classify(context, attemptFailure);
                if (disposition instanceof FailureDisposition.FailFast failFast) {
                    deadLetter(job, claim, context, result.error(), failFast.reasonCode());
                    next = parkForever();
                } else if (disposition instanceof FailureDisposition.DeadLetter deadLetter) {
                    deadLetter(job, claim, context, result.error(), deadLetter.reasonCode());
                    next = parkForever();
                } else if (disposition instanceof FailureDisposition.Retry retryDisposition) {
                    next = retryDisposition.notBefore();
                    meters.retries().increment();
                } else {
                    next = advancePast(registration.schedule(), scheduledAt, ctx.clock.instant());
                }
            } else {
                try {
                    ctx.failureStore.record(new AttemptRecord(claim.executionId().toString(), job.id(),
                            claim.scheduleId(), context.idempotencyKey(), claim.attempt(),
                            context.startedAt(), ctx.clock.instant(), true, null, trace.traceId()));
                } catch (RuntimeException e) {
                    ctx.meterRegistry.counter("horae.failure.record.errors").increment();
                }
                if (registration.misfirePolicy() == MisfirePolicy.CATCH_UP && catchUp > 0) {
                    Optional<Instant> candidate = registration.schedule().nextAfter(scheduledAt);
                    next = candidate.orElseGet(() -> ctx.clock.instant().plus(ctx.leaseDuration));
                    nextCatchUp = catchUp - 1;
                } else {
                    next = advancePast(registration.schedule(), scheduledAt, ctx.clock.instant());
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
                ctx.store.complete(claim, ExecutionResult.skipped(), ctx.clock.instant().plus(ctx.tickInterval));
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
                        0, 1, catchUpRemaining.get(), claim.fireId());
                ctx.store.complete(terminal, aggregate, nextFireAt.get());
            }
        }
    }

    private void deadLetter(JobDefinition job, Claim claim, JobExecutionContext context,
                            String error, String reasonCode) {
        Instant now = ctx.clock.instant();
        String deadId = UUID.randomUUID().toString();
        ctx.failureStore.deadLetter(new DeadLetterEntry(deadId, job.id(), claim.scheduleId(),
                context.idempotencyKey(), error, claim.attempt(), reasonCode, now,
                now.plus(ctx.dlqRetention), context.trace().traceId()));
        ctx.meterRegistry.counter("horae.deadletters", "reason", reasonCode,
                "tenant", job.id().tenant()).increment();
    }

    private Instant parkForever() {
        return ctx.clock.instant().plus(Duration.ofDays(365L * 20));
    }

    /** Listeners never block a job or hold its lease: failures are counted, not propagated. */
    void notifyListeners(Runnable notification) {
        try {
            listenerExecutor.submit(() -> {
                try {
                    notification.run();
                } catch (Throwable failure) {
                    ctx.meterRegistry.counter("horae.listener.errors").increment();
                }
            });
        } catch (java.util.concurrent.RejectedExecutionException ignored) {
            // Shutdown in progress: ctx.listeners are best-effort and must never abort a job.
            ctx.meterRegistry.counter("horae.listener.errors").increment();
        }
    }

    private void runWithTimeout(JobDefinition job, JobExecutionContext context) throws Exception {
        Duration timeout = job.timeout();
        if (timeout == null) {
            job.task().execute(context);
            return;
        }
        Thread worker = Thread.currentThread();
        ScheduledFuture<?> watchdog = ctx.ticker.schedule(worker::interrupt,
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
                claim.shardIndex(), claim.shardTotal(), catchUp, claim.fireId());
        ctx.store.complete(updated, result, nextFireAt);
    }

    /** Advance a schedule until the next fire time is in the future, with a hard scan cap. */
    private Instant advancePast(Schedule schedule, Instant from, Instant now) {
        Instant cursor = from;
        long deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(100);
        for (int i = 0; i < MAX_CATCH_UP_SCAN; i++) {
            if (System.nanoTime() > deadline) {
                ctx.meterRegistry.counter("horae.catchup.budget.exceeded").increment();
                return now.plus(ctx.tickInterval);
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
        return now.plus(ctx.tickInterval);
    }

    private static Duration elapsed(long startedNanos) {
        return Duration.ofNanos(System.nanoTime() - startedNanos);
    }

    private static String describe(Throwable failure) {
        String message = failure.getMessage();
        return failure.getClass().getName() + (message == null ? "" : ": " + message);
    }

    private Meters metersFor(JobDefinition job) {
        return ctx.meters.computeIfAbsent(job.id(), key -> new Meters(ctx.meterRegistry, key));
    }

}
