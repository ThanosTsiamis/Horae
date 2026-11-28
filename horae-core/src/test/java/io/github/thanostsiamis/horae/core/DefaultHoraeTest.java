package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.OverlapPolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.RetryPolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.SchedulerState;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class DefaultHoraeTest {

    private DefaultHorae horae;

    @AfterEach
    void tearDown() {
        if (horae != null) {
            horae.close();
        }
    }

    private DefaultHorae newHorae() {
        horae = DefaultHorae.builder()
                .tickInterval(Duration.ofMillis(10))
                .leaseDuration(Duration.ofSeconds(5))
                .build();
        horae.start();
        return horae;
    }

    @Test
    void runsImmediateJobExactlyOnce() throws Exception {
        DefaultHorae scheduler = newHorae();
        AtomicInteger runs = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(1);
        JobDefinition job = JobDefinition.named("once")
                .running(context -> {
                    runs.incrementAndGet();
                    done.countDown();
                }).build();

        scheduler.schedule(job, Once.at(ScheduleId.of("once-1"),
                Instant.now().minusSeconds(5)), MisfirePolicy.FIRE_ONCE_NOW);

        assertThat(done.await(3, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(150);
        assertThat(runs.get()).isEqualTo(1);
    }

    @Test
    void retriesFailedJobWithBackoff() throws Exception {
        DefaultHorae scheduler = newHorae();
        AtomicInteger attempts = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(3);
        JobDefinition job = JobDefinition.named("flaky")
                .running(context -> {
                    int attempt = attempts.incrementAndGet();
                    done.countDown();
                    if (attempt < 3) {
                        throw new IllegalStateException("transient");
                    }
                })
                .withRetry(RetryPolicy.fixed(Duration.ofMillis(30), 3))
                .build();

        scheduler.schedule(job, Once.at(ScheduleId.of("flaky-1"),
                Instant.now().minusSeconds(1)), MisfirePolicy.FIRE_ONCE_NOW);

        assertThat(done.await(3, TimeUnit.SECONDS)).isTrue();
        awaitUntil(() -> assertThat(scheduler.handle(ScheduleId.of("flaky-1")).info().successfulRuns()).isEqualTo(1));
        assertThat(attempts.get()).isEqualTo(3);
    }

    @Test
    void runsRepeatingJobUntilCancelled() throws Exception {
        DefaultHorae scheduler = newHorae();
        AtomicInteger runs = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(3);
        JobDefinition job = JobDefinition.named("repeat")
                .running(context -> {
                    runs.incrementAndGet();
                    done.countDown();
                }).build();

        ScheduleId id = scheduler.schedule(job,
                FixedRate.every(ScheduleId.of("repeat-1"), Duration.ofMillis(40)),
                MisfirePolicy.SKIP);

        assertThat(done.await(3, TimeUnit.SECONDS)).isTrue();
        scheduler.handle(id).cancel();
        int atCancel = runs.get();
        Thread.sleep(150);
        assertThat(runs.get()).isEqualTo(atCancel);
    }

    @Test
    void doesNotDoubleFireWhenTwoNodesShareAStore() throws Exception {
        InMemoryJobStore shared = new InMemoryJobStore();
        horae = DefaultHorae.builder().store(shared).tickInterval(Duration.ofMillis(10))
                .misfireThreshold(Duration.ofHours(1)).build();
        DefaultHorae nodeA = horae;
        DefaultHorae nodeB = DefaultHorae.builder().store(shared).tickInterval(Duration.ofMillis(10))
                .misfireThreshold(Duration.ofHours(1)).build();
        try {
            AtomicInteger runs = new AtomicInteger();
            CountDownLatch done = new CountDownLatch(1);
            JobDefinition job = JobDefinition.named("shared")
                    .running(context -> {
                        runs.incrementAndGet();
                        done.countDown();
                    }).build();
            ScheduleId id = ScheduleId.of("shared-1");
            Instant fireAt = Instant.now().minusSeconds(1);
            nodeA.schedule(job, Once.at(id, fireAt), MisfirePolicy.FIRE_ONCE_NOW);
            nodeB.schedule(job, Once.at(id, fireAt), MisfirePolicy.FIRE_ONCE_NOW);
            nodeA.start();
            nodeB.start();

            assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
            Thread.sleep(200);
            assertThat(runs.get()).isEqualTo(1);
        } finally {
            nodeB.close();
        }
    }

    @Test
    void pauseStopsExecutionAndResumeRestartsIt() throws Exception {
        DefaultHorae scheduler = newHorae();
        AtomicInteger runs = new AtomicInteger();
        JobDefinition job = JobDefinition.named("pausable")
                .running(context -> runs.incrementAndGet()).build();
        ScheduleId id = scheduler.schedule(job,
                FixedRate.every(ScheduleId.of("pause-1"), Duration.ofMillis(40)),
                MisfirePolicy.SKIP);

        awaitUntil(() -> assertThat(runs.get()).isGreaterThan(0));
        scheduler.handle(id).pause();
        Thread.sleep(100); // let work already claimed before the pause drain
        int pausedAt = runs.get();
        Thread.sleep(150);
        assertThat(runs.get()).isEqualTo(pausedAt);
        scheduler.handle(id).resume();
        awaitUntil(() -> assertThat(runs.get()).isGreaterThan(pausedAt));
    }

    @Test
    void respectsPerJobConcurrencyLimit() throws Exception {
        DefaultHorae scheduler = DefaultHorae.builder()
                .tickInterval(Duration.ofMillis(10))
                .maxConcurrentExecutions(100)
                .build();
        horae = scheduler;
        scheduler.start();
        AtomicInteger active = new AtomicInteger();
        AtomicInteger maxActive = new AtomicInteger();
        CountDownLatch done = new CountDownLatch(4);
        JobDefinition job = JobDefinition.named("limited")
                .running(context -> {
                    int current = active.incrementAndGet();
                    maxActive.accumulateAndGet(current, Math::max);
                    try {
                        Thread.sleep(60);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    } finally {
                        active.decrementAndGet();
                        done.countDown();
                    }
                })
                .maxConcurrency(1)
                .allowConcurrentExecution()
                .build();
        scheduler.schedule(job, FixedRate.every(ScheduleId.of("limit-1"), Duration.ofMillis(10)),
                MisfirePolicy.SKIP);

        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(maxActive.get()).isEqualTo(1);
    }

    @Test
    void shardsRunOncePerIndex() throws Exception {
        DefaultHorae scheduler = newHorae();
        List<Integer> indices = new java.util.concurrent.CopyOnWriteArrayList<>();
        CountDownLatch done = new CountDownLatch(3);
        JobDefinition job = JobDefinition.named("sharded")
                .running(context -> {
                    indices.add(context.shardIndex());
                    done.countDown();
                })
                .shards(3)
                .build();
        scheduler.schedule(job, Once.at(ScheduleId.of("shard-1"), Instant.now().minusSeconds(1)),
                MisfirePolicy.FIRE_ONCE_NOW);

        assertThat(done.await(3, TimeUnit.SECONDS)).isTrue();
        assertThat(indices).containsExactlyInAnyOrder(0, 1, 2);
    }

    @Test
    void exposesStableIdempotencyKey() throws Exception {
        DefaultHorae scheduler = newHorae();
        java.util.List<String> keys = new java.util.concurrent.CopyOnWriteArrayList<>();
        CountDownLatch done = new CountDownLatch(2);
        JobDefinition job = JobDefinition.named("idem")
                .running(context -> {
                    keys.add(context.idempotencyKey());
                    done.countDown();
                })
                .shards(2)
                .maxConcurrency(2)
                .build();
        scheduler.schedule(job, Once.at(ScheduleId.of("idem-1"), Instant.now().minusSeconds(1)),
                MisfirePolicy.FIRE_ONCE_NOW);

        assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
        assertThat(keys).hasSize(2).doesNotHaveDuplicates();
        assertThat(keys).allSatisfy(key -> assertThat(key).contains("idem"));
        assertThat(keys).anySatisfy(key -> assertThat(key).contains(":0:"));
        assertThat(keys).anySatisfy(key -> assertThat(key).contains(":1:"));
    }

    @Test
    void forbidOverlapSkipsOccurrenceWhilePreviousRuns() throws Exception {
        DefaultHorae scheduler = newHorae();
        AtomicInteger starts = new AtomicInteger();
        CountDownLatch firstStarted = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        JobDefinition job = JobDefinition.named("overlap")
                .running(context -> {
                    if (starts.incrementAndGet() == 1) {
                        firstStarted.countDown();
                        release.await();
                    }
                })
                .overlap(OverlapPolicy.FORBID)
                .build();
        scheduler.schedule(job, FixedRate.every(ScheduleId.of("overlap-1"), Duration.ofMillis(10)),
                MisfirePolicy.SKIP);

        assertThat(firstStarted.await(3, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(100);
        release.countDown();
        assertThat(starts.get()).isLessThan(10);
    }

    @Test
    void tenantIsCarriedInJobIdentityAndSnapshot() {
        DefaultHorae scheduler = DefaultHorae.builder().build();
        horae = scheduler;
        JobDefinition job = JobDefinition.tenant("reports", "daily", "acme")
                .running(context -> {})
                .build();
        ScheduleId id = scheduler.schedule(job,
                Once.at(ScheduleId.of("tenant-1"), Instant.now().plusSeconds(60)), MisfirePolicy.SKIP);
        assertThat(id.value()).startsWith("acme/");
        assertThat(job.id().tenant()).isEqualTo("acme");
        assertThat(scheduler.handle(id).info().tenant()).isEqualTo("acme");
        assertThat(job.id().toString()).startsWith("acme/");
    }

    @Test
    void jitteredRetryStaysWithinBounds() {
        RetryPolicy policy = RetryPolicy.exponentialWithJitter(
                Duration.ofMillis(50), Duration.ofMillis(200), 4);
        for (int attempt = 1; attempt < 4; attempt++) {
            Duration delay = policy.nextDelay(attempt).orElseThrow();
            assertThat(delay.toMillis()).isBetween(1L, 200L);
        }
        assertThat(policy.nextDelay(4)).isEmpty();
    }

    @Test
    void rejectsDangerousConfiguration() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        DefaultHorae.builder().tickInterval(Duration.ZERO).build())
                .isInstanceOf(HoraeException.class).hasMessageContaining("tickInterval");
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        DefaultHorae.builder().leaseDuration(Duration.ofMillis(1)).build())
                .isInstanceOf(HoraeException.class).hasMessageContaining("leaseDuration");
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        DefaultHorae.builder().claimBatchSize(0).build())
                .isInstanceOf(HoraeException.class).hasMessageContaining("claimBatchSize");
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        DefaultHorae.builder().maxConcurrentExecutions(-1).build())
                .isInstanceOf(HoraeException.class).hasMessageContaining("maxConcurrentExecutions");
    }

    @Test
    void deadLettersExhaustedFailuresAndCanReplay() throws Exception {
        InMemoryFailureStore failures = new InMemoryFailureStore();
        horae = DefaultHorae.builder()
                .tickInterval(Duration.ofMillis(10))
                .failureStore(failures)
                .dlqRetention(Duration.ofDays(1))
                .build();
        DefaultHorae scheduler = horae;
        scheduler.start();
        AtomicInteger attempts = new AtomicInteger();
        JobDefinition job = JobDefinition.named("poison")
                .running(context -> {
                    attempts.incrementAndGet();
                    throw new IllegalStateException("always fails");
                })
                .withRetry(RetryPolicy.fixed(Duration.ofMillis(20), 2))
                .build();
        ScheduleId id = scheduler.schedule(job,
                Once.at(ScheduleId.of("poison-1"), Instant.now().minusSeconds(1)),
                MisfirePolicy.FIRE_ONCE_NOW);

        awaitUntil(() -> {
            org.assertj.core.api.Assertions.assertThat(failures.listDead()).hasSize(1);
        });
        var dead = failures.listDead().get(0);
        org.assertj.core.api.Assertions.assertThat(dead.exhaustedCondition()).isEqualTo("MAX_ATTEMPTS");
        org.assertj.core.api.Assertions.assertThat(failures.history()).hasSize(2);

        var result = scheduler.replay(dead.deadId(), Instant.now());
        org.assertj.core.api.Assertions.assertThat(result.accepted()).isTrue();
        org.assertj.core.api.Assertions.assertThat(failures.listDead()).isEmpty();
        org.assertj.core.api.Assertions.assertThat(result.notBefore()).isNotNull();
    }

    @Test
    void closeReleasesLeasesAfterDrain() throws Exception {
        InMemoryJobStore store = new InMemoryJobStore();
        horae = DefaultHorae.builder()
                .store(store)
                .tickInterval(Duration.ofMillis(10))
                .shutdownTimeout(Duration.ofMillis(100))
                .build();
        DefaultHorae scheduler = horae;
        scheduler.start();
        CountDownLatch started = new CountDownLatch(1);
        JobDefinition job = JobDefinition.named("draining")
                .running(context -> {
                    started.countDown();
                    try {
                        Thread.sleep(2000);
                    } catch (InterruptedException e) {
                        Thread.currentThread().interrupt();
                    }
                })
                .build();
        ScheduleId id = scheduler.schedule(job,
                Once.at(ScheduleId.of("drain-1"), Instant.now().minusSeconds(1)),
                MisfirePolicy.FIRE_ONCE_NOW);

        assertThat(started.await(3, TimeUnit.SECONDS)).isTrue();
        scheduler.close();

        assertThat(store.state(id).owner()).isNull();
    }

    @Test
    void lifecycleStatesAreExposed() {
        DefaultHorae scheduler = DefaultHorae.builder().build();
        horae = scheduler;
        assertThat(scheduler.state()).isEqualTo(SchedulerState.NEW);
        scheduler.start();
        assertThat(scheduler.state()).isEqualTo(SchedulerState.STARTED);
        scheduler.pause();
        assertThat(scheduler.state()).isEqualTo(SchedulerState.PAUSED);
        scheduler.resume();
        assertThat(scheduler.state()).isEqualTo(SchedulerState.STARTED);
    }

    private static void awaitUntil(Runnable assertion) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        Throwable last = null;
        while (System.nanoTime() < deadline) {
            try {
                assertion.run();
                return;
            } catch (Throwable e) {
                last = e;
                Thread.sleep(20);
            }
        }
        if (last instanceof Error error) {
            throw error;
        }
        throw new AssertionError(last);
    }
}
