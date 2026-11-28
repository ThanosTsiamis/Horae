package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.cron.Cron;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ExtrasTest {

    private static final Instant T0 = Instant.parse("2026-01-01T00:00:00Z");

    private static JobExecutionContext context(String idempotencyKey, String tenant) {
        return new JobExecutionContext(
                JobId.tenant("group", "job", tenant),
                ScheduleId.of("test-schedule"),
                UUID.randomUUID(),
                idempotencyKey,
                T0,
                T0.plusMillis(5),
                JobData.of("foo", "bar"),
                1,
                3,
                0,
                1,
                io.github.thanostsiamis.horae.api.TraceContext.NONE);
    }

    // ------------------------------------------------------------------ (1)

    @Test
    void flexibleWindowJitterIsDeterministicAcrossFleetInstances() {
        Duration window = Duration.ofSeconds(5);
        Schedule delegate = FixedRate.every(ScheduleId.of("fleet-job"), Duration.ofSeconds(30));
        FlexibleWindow first = FlexibleWindow.withFlexibleWindow(delegate, window);
        FlexibleWindow second = FlexibleWindow.withFlexibleWindow(
                FixedRate.every(ScheduleId.of("fleet-job"), Duration.ofSeconds(30)), window);

        Instant wrappedA = first.firstFireAt(T0);
        Instant wrappedB = second.firstFireAt(T0);

        assertThat(wrappedA).isEqualTo(wrappedB);
        assertThat(wrappedA).isEqualTo(first.firstFireAt(T0));
        assertThat(wrappedA).isAfterOrEqualTo(T0);
        assertThat(wrappedA).isBefore(T0.plus(window));
        assertThat(first.delegate()).isSameAs(delegate);
        assertThat(first.id()).isEqualTo(delegate.id());
        assertThat(first.window()).isEqualTo(window);
    }

    @Test
    void flexibleWindowDifferentIdsProduceDifferentJitter() {
        Duration window = Duration.ofSeconds(30);
        Set<Long> delays = new HashSet<>();
        for (int i = 0; i < 24; i++) {
            Schedule base = FixedRate.every(ScheduleId.of("job-" + i), Duration.ofMinutes(1));
            Instant wrapped = FlexibleWindow.of(base, window).firstFireAt(T0);
            delays.add(Duration.between(T0, wrapped).toMillis());
        }
        assertThat(delays).hasSizeGreaterThan(1);
        assertThat(delays).allSatisfy(ms -> assertThat(ms).isBetween(0L, 29_999L));
    }

    @Test
    void flexibleWindowAddsBoundedDeterministicJitterToEveryFire() {
        Duration period = Duration.ofSeconds(30);
        Duration window = Duration.ofSeconds(5);
        ScheduleId id = ScheduleId.of("drift-check");
        Schedule delegate = FixedRate.every(id, period);
        FlexibleWindow wrapped = FlexibleWindow.withFlexibleWindow(delegate, window);

        Instant previous = wrapped.firstFireAt(T0);
        Set<Long> observed = new HashSet<>();
        for (int i = 0; i < 20; i++) {
            Instant rawNext = delegate.nextAfter(previous).orElseThrow();
            Instant next = wrapped.nextAfter(previous).orElseThrow();

            // Independent oracle: a one-shot wrapper with the same id at the
            // same raw fire time must produce exactly the same delay.
            Instant oracle = FlexibleWindow.of(Once.at(id, rawNext), window).firstFireAt(T0);
            assertThat(next).isEqualTo(oracle);
            long delayMillis = Duration.between(rawNext, next).toMillis();
            assertThat(delayMillis).isBetween(0L, 4_999L);
            assertThat(next).isAfter(previous);
            observed.add(delayMillis);
            previous = next;
        }
        assertThat(observed).hasSizeGreaterThan(3);
        assertThat(wrapped.repeating()).isTrue();
    }

    @Test
    void flexibleWindowSupportsZeroWindowOneShotAndCronConvenience() {
        Schedule base = Once.at(ScheduleId.of("once-window"), T0.plusSeconds(10));
        FlexibleWindow exact = FlexibleWindow.of(base, Duration.ZERO);
        assertThat(exact.firstFireAt(T0)).isEqualTo(T0.plusSeconds(10));
        assertThat(exact.nextAfter(T0.plusSeconds(10))).isEmpty();
        assertThat(exact.repeating()).isFalse();

        Cron cron = Cron.named("cron-flex", "0 0 12 * * ?");
        FlexibleWindow cronWindow = FlexibleWindow.withFlexibleWindow(cron, Duration.ofSeconds(3));
        assertThat(cronWindow.delegate()).isSameAs(cron);
        assertThat(cronWindow.id()).isEqualTo(cron.id());
        assertThat(cronWindow.repeating()).isTrue();
        Instant cronBase = Instant.parse("2026-01-01T12:00:00Z");
        assertThat(Duration.between(cronBase, cronWindow.firstFireAt(T0)).toMillis())
                .isBetween(0L, 2_999L);

        assertThatThrownBy(() -> FlexibleWindow.of(base, Duration.ofSeconds(-1)))
                .isInstanceOf(HoraeException.class)
                .hasMessageContaining("must not be negative");
    }

    // ------------------------------------------------------------------ (2)

    @Test
    void rateLimiterBurstIsExhaustedThenRejects() {
        NanoClock clock = new NanoClock(1_000_000_000L);
        PerTenantRateLimiter limiter = new PerTenantRateLimiter(1.0, 3, clock::now);
        ExecutionGate gate = limiter;

        assertThat(gate.tryAcquire("acme")).isTrue();
        assertThat(gate.tryAcquire("acme")).isTrue();
        assertThat(gate.tryAcquire("acme")).isTrue();
        assertThat(gate.tryAcquire("acme")).isFalse();
        assertThat(gate.tryAcquire("acme")).isFalse();

        assertThat(gate.tryAcquire("other")).isTrue();
        assertThat(limiter.activeTenants()).isEqualTo(2);
    }

    @Test
    void rateLimiterRefillsAtConfiguredRate() {
        NanoClock clock = new NanoClock(1_000_000_000L);
        PerTenantRateLimiter limiter = new PerTenantRateLimiter(2.0, 1, clock::now);

        assertThat(limiter.tryAcquire("acme")).isTrue();
        assertThat(limiter.tryAcquire("acme")).isFalse();

        clock.advance(Duration.ofMillis(499));
        assertThat(limiter.tryAcquire("acme")).isFalse();
        clock.advance(Duration.ofMillis(1));
        assertThat(limiter.tryAcquire("acme")).isTrue();
        assertThat(limiter.tryAcquire("acme")).isFalse();

        clock.advance(Duration.ofMillis(500));
        assertThat(limiter.tryAcquire("acme")).isTrue();
    }

    @Test
    void rateLimiterNeverExceedsBurstAfterLongIdle() {
        NanoClock clock = new NanoClock(0L);
        PerTenantRateLimiter limiter = PerTenantRateLimiter.per(Duration.ofSeconds(1), 100, 2);
        assertThat(limiter.tokensPerSecond()).isEqualTo(100.0);

        // ~1 second of real time from System.nanoTime is not guaranteed here,
        // so exercise the cap with the injectable clock instead.
        PerTenantRateLimiter injected = new PerTenantRateLimiter(100.0, 2, clock::now);
        assertThat(injected.tryAcquire("acme")).isTrue();
        assertThat(injected.tryAcquire("acme")).isTrue();
        assertThat(injected.tryAcquire("acme")).isFalse();

        clock.advance(Duration.ofHours(1));
        assertThat(injected.tryAcquire("acme")).isTrue();
        assertThat(injected.tryAcquire("acme")).isTrue();
        assertThat(injected.tryAcquire("acme")).isFalse();
        assertThat(limiter.burstCapacity()).isEqualTo(2);
    }

    @Test
    void rateLimiterIsThreadSafePerTenant() throws Exception {
        PerTenantRateLimiter limiter = new PerTenantRateLimiter(0.0001, 10);
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);
        List<Future<Boolean>> results = new ArrayList<>();
        try {
            for (int i = 0; i < 60; i++) {
                results.add(pool.submit(() -> {
                    start.await();
                    return limiter.tryAcquire("same-tenant");
                }));
            }
            start.countDown();
            int successes = 0;
            for (Future<Boolean> result : results) {
                if (result.get(5, TimeUnit.SECONDS)) {
                    successes++;
                }
            }
            assertThat(successes).isEqualTo(10);
            assertThat(limiter.activeTenants()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void rateLimiterValidatesConfiguration() {
        assertThatThrownBy(() -> new PerTenantRateLimiter(0.0, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> new PerTenantRateLimiter(1.0, 0))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(() -> PerTenantRateLimiter.per(Duration.ZERO, 1, 1))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(PerTenantRateLimiter.perSecond(5.0, 10).tryAcquire("t")).isTrue();
    }

    // ------------------------------------------------------------------ (3)

    @Test
    void dedupeRejectsDuplicateLiveKeys() {
        InstantClock clock = new InstantClock(T0);
        DurableDeduplicator dedupe = new DurableDeduplicator(clock::now, 100, Duration.ofSeconds(10));

        assertThat(dedupe.firstSeen("key", T0.plusSeconds(60))).isTrue();
        assertThat(dedupe.firstSeen("key", T0.plusSeconds(120))).isFalse();
        assertThat(dedupe.firstSeen("key", T0.plusSeconds(120))).isFalse();
        assertThat(dedupe.size()).isEqualTo(1);
    }

    @Test
    void dedupeAllowsKeyReuseAfterExpiry() {
        InstantClock clock = new InstantClock(T0);
        DurableDeduplicator dedupe = new DurableDeduplicator(clock::now, 100, Duration.ofSeconds(10));

        assertThat(dedupe.firstSeen("key", T0.plusSeconds(10))).isTrue();
        clock.advance(Duration.ofSeconds(9));
        assertThat(dedupe.firstSeen("key", T0.plusSeconds(60))).isFalse();

        clock.advance(Duration.ofSeconds(1));
        assertThat(dedupe.firstSeen("key", T0.plusSeconds(60))).isTrue();
        assertThat(dedupe.firstSeen("key", T0.plusSeconds(60))).isFalse();
    }

    @Test
    void dedupeConcurrentFirstSeenHasExactlyOneWinner() throws Exception {
        DurableDeduplicator dedupe = new DurableDeduplicator();
        Instant expiresAt = Instant.now().plus(Duration.ofHours(1));
        ExecutorService pool = Executors.newFixedThreadPool(16);
        CountDownLatch start = new CountDownLatch(1);
        AtomicInteger winners = new AtomicInteger();
        List<Future<?>> futures = new ArrayList<>();
        try {
            for (int i = 0; i < 40; i++) {
                futures.add(pool.submit(() -> {
                    start.await();
                    if (dedupe.firstSeen("same-key", expiresAt)) {
                        winners.incrementAndGet();
                    }
                    return null;
                }));
            }
            start.countDown();
            for (Future<?> future : futures) {
                future.get(5, TimeUnit.SECONDS);
            }
            assertThat(winners.get()).isEqualTo(1);
            assertThat(dedupe.size()).isEqualTo(1);
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void dedupeCleanupRemovesExpiredKeysAndBoundsMemory() {
        InstantClock clock = new InstantClock(T0);
        DurableDeduplicator dedupe = new DurableDeduplicator(clock::now, 3, Duration.ofSeconds(10));
        for (int i = 0; i < 5; i++) {
            assertThat(dedupe.firstSeen("k" + i, T0.plusSeconds(60))).isTrue();
        }
        assertThat(dedupe.size()).isEqualTo(dedupe.maxKeys());

        clock.advance(Duration.ofSeconds(61));
        assertThat(dedupe.cleanup(clock.now())).isGreaterThan(0);
        assertThat(dedupe.size()).isZero();
    }

    @Test
    void dedupeLazySweepKeepsBoundWithoutExplicitCleanup() {
        InstantClock clock = new InstantClock(T0);
        DurableDeduplicator dedupe = new DurableDeduplicator(clock::now, 4, Duration.ofSeconds(2));
        for (int i = 0; i < 8; i++) {
            assertThat(dedupe.firstSeen("s" + i, T0.plusSeconds(60))).isTrue();
        }
        assertThat(dedupe.size()).isEqualTo(4);

        clock.advance(Duration.ofSeconds(3));
        assertThat(dedupe.firstSeen("after-sweep", T0.plusSeconds(60))).isTrue();
        assertThat(dedupe.size()).isLessThanOrEqualTo(4);
    }

    // ------------------------------------------------------------------ (4)

    @Test
    void quartzBridgeInvokesFakeJobThroughCustomAdapter() throws Exception {
        PojoQuartz.Job target = new PojoQuartz.Job();
        QuartzBridge bridge = QuartzBridge.wrap(target, ctx -> {
            PojoQuartz.JobExecutionContext quartzContext = new PojoQuartz.JobExecutionContext();
            quartzContext.idempotencyKey = ctx.idempotencyKey();
            quartzContext.jobName = ctx.jobId().name();
            return quartzContext;
        });

        bridge.execute(context("quartz-key-1", ""));

        assertThat(PojoQuartz.Job.seenKey).isEqualTo("quartz-key-1");
        assertThat(PojoQuartz.Job.seenName).isEqualTo("job");
        assertThat(bridge.target()).isSameAs(target);
        assertThat(bridge.executeMethod().getName()).isEqualTo("execute");
    }

    @Test
    void quartzBridgeDefaultAdapterPopulatesBeanContext() throws Exception {
        QuartzBridge.wrap(new PojoQuartz.Job()).execute(context("quartz-key-2", "acme"));

        assertThat(PojoQuartz.Job.seenKey).isEqualTo("quartz-key-2");
        assertThat(PojoQuartz.Job.seenName).isEqualTo("job");
    }

    @Test
    void quartzBridgeDefaultAdapterProxiesInterfaceContext() throws Exception {
        QuartzBridge.wrap(new InterfaceQuartz.Job()).execute(context("quartz-key-3", ""));

        assertThat(InterfaceQuartz.Job.seenName).isEqualTo("job");
        assertThat(InterfaceQuartz.Job.seenFireInstanceId).isNotNull();
        assertThat(InterfaceQuartz.Job.seenRefireCount).isZero();
        assertThat(InterfaceQuartz.Job.seenRecovering).isFalse();
        assertThat(InterfaceQuartz.Job.seenData).containsEntry("foo", "bar");
    }

    @Test
    void quartzBridgeLoadsByClassNameAndPropagatesJobExceptions() throws ClassNotFoundException {
        QuartzBridge bridge = QuartzBridge.wrap(PojoQuartz.Job.class.getName());
        assertThat(bridge.target()).isInstanceOf(PojoQuartz.Job.class);

        QuartzBridge throwing = QuartzBridge.wrap(new ThrowingQuartz.Job(),
                ctx -> new ThrowingQuartz.JobExecutionContext());
        assertThatThrownBy(() -> throwing.execute(context("k", "")))
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("boom");

        assertThatThrownBy(() -> QuartzBridge.wrap(new Object()))
                .isInstanceOf(HoraeException.class)
                .hasMessageContaining("execute(JobExecutionContext)");
    }

    // ------------------------------------------------------------ test fakes

    /** Stands in for an org.quartz.Job whose context is a concrete bean. */
    static final class PojoQuartz {
        public static class JobExecutionContext {
            public String idempotencyKey;
            public String jobName;
        }

        public static class Job {
            static String seenKey;
            static String seenName;

            public void execute(JobExecutionContext ctx) {
                seenKey = ctx.idempotencyKey;
                seenName = ctx.jobName;
            }
        }
    }

    /** Stands in for a real Quartz Job whose context type is an interface. */
    static final class InterfaceQuartz {
        public interface JobExecutionContext {
            String getName();

            String getFireInstanceId();

            Map<String, Object> getMergedJobDataMap();

            int getRefireCount();

            boolean isRecovering();
        }

        public static class Job {
            static String seenName;
            static String seenFireInstanceId;
            static int seenRefireCount;
            static boolean seenRecovering;
            static Map<String, Object> seenData;

            public void execute(JobExecutionContext ctx) {
                seenName = ctx.getName();
                seenFireInstanceId = ctx.getFireInstanceId();
                seenRefireCount = ctx.getRefireCount();
                seenRecovering = ctx.isRecovering();
                seenData = ctx.getMergedJobDataMap();
            }
        }
    }

    static final class ThrowingQuartz {
        public static class JobExecutionContext {
        }

        public static class Job {
            public void execute(JobExecutionContext ctx) {
                throw new IllegalStateException("boom");
            }
        }
    }

    static final class NanoClock {
        private long now;

        NanoClock(long now) {
            this.now = now;
        }

        long now() {
            return now;
        }

        void advance(Duration amount) {
            now += amount.toNanos();
        }
    }

    static final class InstantClock {
        private Instant now;

        InstantClock(Instant now) {
            this.now = now;
        }

        Instant now() {
            return now;
        }

        void advance(Duration amount) {
            now = now.plus(amount);
        }
    }
}
