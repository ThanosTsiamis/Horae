package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.github.thanostsiamis.horae.api.spi.JobStore;
import io.github.thanostsiamis.horae.api.spi.TraceContextProvider;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.micrometer.observation.ObservationRegistry;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Behavioural checks for the lease and misfire paths that the basic tests never reach. */
class HeartbeatAndMisfireTest {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");

    private static void awaitUntil(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (!condition.getAsBoolean() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(condition.getAsBoolean()).isTrue();
    }

    @Test
    void longRunningClaimSurvivesLeaseExpiryBecauseHeartbeatsRenewIt() throws Exception {
        InMemoryJobStore store = new InMemoryJobStore();
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicInteger runs = new AtomicInteger();
        JobDefinition job = JobDefinition.named("long-running").running(context -> {
            runs.incrementAndGet();
            started.countDown();
            try {
                release.await(5, TimeUnit.SECONDS);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
        }).build();
        DefaultHorae nodeA = DefaultHorae.builder().store(store)
                .leaseDuration(Duration.ofMillis(300)).tickInterval(Duration.ofMillis(10))
                .misfireThreshold(Duration.ofHours(1)).build();
        DefaultHorae nodeB = DefaultHorae.builder().store(store)
                .leaseDuration(Duration.ofMillis(300)).tickInterval(Duration.ofMillis(10))
                .misfireThreshold(Duration.ofHours(1)).build();
        nodeA.start();
        nodeB.start();
        try {
            ScheduleId id = ScheduleId.of("heartbeat-1");
            nodeA.schedule(job, FixedRate.every(id, Duration.ofMillis(50)), MisfirePolicy.FIRE_ONCE_NOW);
            nodeB.schedule(job, FixedRate.every(id, Duration.ofMillis(50)), MisfirePolicy.FIRE_ONCE_NOW);
            assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();

            // Three lease durations pass while the first execution is still running.
            Thread.sleep(900);
            assertThat(runs.get()).as("lease renewed, so the second node must not re-claim").isEqualTo(1);

            release.countDown();
            awaitUntil(() -> store.state(id).successfulRuns() == 1);
        } finally {
            release.countDown();
            nodeB.close();
            nodeA.close();
        }
    }

    @Test
    void retentionSweepRunsOnEveryHundredthHeartbeat() {
        AtomicInteger purges = new AtomicInteger();
        FailureStore real = new InMemoryFailureStore();
        FailureStore counted = (FailureStore) Proxy.newProxyInstance(
                FailureStore.class.getClassLoader(), new Class<?>[]{FailureStore.class},
                (proxy, method, args) -> {
                    Object result;
                    try {
                        result = method.invoke(real, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                    if (method.getName().equals("purgeBefore")) {
                        purges.incrementAndGet();
                    }
                    return result;
                });
        InMemoryJobStore store = new InMemoryJobStore();
        SchedulerContext context = new SchedulerContext(store, Clock.fixed(T0, ZoneOffset.UTC),
                Executors.newVirtualThreadPerTaskExecutor(), new SimpleMeterRegistry(),
                ObservationRegistry.NOOP, List.of(), Duration.ofSeconds(30), Duration.ofMillis(10),
                Duration.ofSeconds(1), 256, new InMemoryCalendarStore(), counted, null,
                Duration.ofDays(365L * 20), null, TraceContextProvider.none());
        JobExecutor executor = new JobExecutor(context, 1000, 1000, () -> true);
        try {
            for (int i = 0; i < 100; i++) {
                executor.heartbeat();
            }
            assertThat(purges.get()).isEqualTo(1);
        } finally {
            executor.shutdown();
            context.ticker.shutdownNow();
            store.close();
        }
    }

    @Test
    void skipMisfireParksOneShotScheduleWithoutRunningIt() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        DefaultHorae node = DefaultHorae.builder()
                .clock(Clock.fixed(T0, ZoneOffset.UTC)).tickInterval(Duration.ofMillis(10)).build();
        node.start();
        try {
            ScheduleId id = ScheduleId.of("skip-misfire");
            node.schedule(JobDefinition.named("skip-misfire").running(c -> runs.incrementAndGet()).build(),
                    Once.at(id, T0.minus(Duration.ofHours(1))), MisfirePolicy.SKIP);
            Thread.sleep(150);
            assertThat(runs.get()).isZero();
            assertThat(node.handle(id).info().nextFireAt())
                    .isEqualTo(T0.plus(Duration.ofDays(365L * 20)));
        } finally {
            node.close();
        }
    }

    @Test
    void catchUpBudgetBoundsRepeatedFiresOfAOneShot() throws Exception {
        AtomicInteger runs = new AtomicInteger();
        DefaultHorae node = DefaultHorae.builder()
                .tickInterval(Duration.ofMillis(10)).leaseDuration(Duration.ofMillis(50)).build();
        node.start();
        try {
            ScheduleId id = ScheduleId.of("catch-up");
            node.schedule(JobDefinition.named("catch-up").running(c -> runs.incrementAndGet()).build(),
                    Once.at(id, Instant.now().minus(Duration.ofSeconds(10))), MisfirePolicy.CATCH_UP);
            awaitUntil(() -> runs.get() >= 11);
            Thread.sleep(200);
            assertThat(runs.get()).as("default catch-up budget is 10 plus the first fire").isEqualTo(11);
        } finally {
            node.close();
        }
    }

    @Test
    void replaceOverlapInterruptsThePreviousExecutionWhenItsLeaseIsLost() throws Exception {
        // A lost heartbeat is what makes a second claim possible while the first job is still running.
        InMemoryJobStore raw = new InMemoryJobStore();
        JobStore noHeartbeat = (JobStore) Proxy.newProxyInstance(
                JobStore.class.getClassLoader(), new Class<?>[]{JobStore.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("heartbeat")) {
                        return null;
                    }
                    try {
                        return method.invoke(raw, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        AtomicInteger interrupts = new AtomicInteger();
        JobDefinition job = JobDefinition.named("replace")
                .running(context -> {
                    try {
                        Thread.sleep(5000);
                    } catch (InterruptedException e) {
                        interrupts.incrementAndGet();
                        Thread.currentThread().interrupt();
                    }
                })
                .overlap(io.github.thanostsiamis.horae.api.OverlapPolicy.REPLACE)
                .build();
        DefaultHorae node = DefaultHorae.builder().store(noHeartbeat)
                .tickInterval(Duration.ofMillis(10)).leaseDuration(Duration.ofMillis(50))
                .misfireThreshold(Duration.ofHours(1)).shutdownTimeout(Duration.ofMillis(100)).build();
        node.start();
        try {
            ScheduleId id = ScheduleId.of("replace-1");
            node.schedule(job, FixedRate.every(id, Duration.ofMillis(10)), MisfirePolicy.FIRE_ONCE_NOW);
            awaitUntil(() -> interrupts.get() >= 1);
            assertThat(interrupts.get()).isPositive();
        } finally {
            node.close();
        }
    }
}
