package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class QuotaTest {

    @Test
    void inMemoryQuotaEnforcesLimitAndResetsEachWindow() {
        InMemoryQuotaStore store = new InMemoryQuotaStore();
        Instant window = Instant.parse("2026-01-01T10:00:00Z");
        assertThat(store.tryAcquire("acme", window, Duration.ofMinutes(1), 2).allowed()).isTrue();
        assertThat(store.tryAcquire("acme", window, Duration.ofMinutes(1), 2).allowed()).isTrue();
        assertThat(store.tryAcquire("acme", window, Duration.ofMinutes(1), 2).allowed()).isFalse();
        assertThat(store.tryAcquire("acme", window.plusSeconds(60), Duration.ofMinutes(1), 2).allowed()).isTrue();
        assertThat(store.tryAcquire("other", window, Duration.ofMinutes(1), 2).allowed()).isTrue();
    }

    @Test
    void quotaGateUsesTenantAndFixedClock() {
        InMemoryQuotaStore store = new InMemoryQuotaStore();
        Clock clock = Clock.fixed(Instant.parse("2026-01-01T10:00:30Z"), ZoneOffset.UTC);
        DistributedQuotaGate gate = new DistributedQuotaGate(store, 1, Duration.ofMinutes(1), clock);
        assertThat(gate.tryAcquire("acme")).isTrue();
        assertThat(gate.tryAcquire("acme")).isFalse();
        assertThat(gate.tryAcquire("beta")).isTrue();
    }

    @Test
    void deniedJobIsRetriedWhenGateOpens() throws Exception {
        DefaultHorae horae = DefaultHorae.builder()
                .tickInterval(Duration.ofMillis(10))
                .build();
        try {
            AtomicInteger checks = new AtomicInteger();
            horae.close();
            horae = DefaultHorae.builder()
                    .tickInterval(Duration.ofMillis(10))
                    .executionGate(tenant -> checks.incrementAndGet() > 2)
                    .build();
            horae.start();
            CountDownLatch ran = new CountDownLatch(1);
            JobDefinition job = JobDefinition.named("gated")
                    .running(context -> ran.countDown())
                    .build();
            horae.schedule(job, FixedRate.every(ScheduleId.of("gated-1"), Duration.ofMillis(30)),
                    MisfirePolicy.SKIP);
            assertThat(ran.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(checks.get()).isGreaterThan(2);
        } finally {
            horae.close();
        }
    }

    @Test
    void higherPriorityClaimRunsFirstWhenGlobalConcurrencyIsOne() throws Exception {
        DefaultHorae horae = DefaultHorae.builder()
                .tickInterval(Duration.ofMillis(10))
                .maxConcurrentExecutions(1)
                .build();
        try {
            List<String> order = new ArrayList<>();
            CountDownLatch done = new CountDownLatch(2);
            JobDefinition low = JobDefinition.named("low")
                    .running(context -> {
                        order.add("low");
                        done.countDown();
                    })
                    .priority(1)
                    .build();
            JobDefinition high = JobDefinition.named("high")
                    .running(context -> {
                        order.add("high");
                        done.countDown();
                    })
                    .priority(9)
                    .build();
            Instant fireAt = Instant.now().minusSeconds(1);
            horae.schedule(low, io.github.thanostsiamis.horae.api.Once.at(ScheduleId.of("low-1"), fireAt),
                    MisfirePolicy.FIRE_ONCE_NOW);
            horae.schedule(high, io.github.thanostsiamis.horae.api.Once.at(ScheduleId.of("high-1"), fireAt),
                    MisfirePolicy.FIRE_ONCE_NOW);
            horae.start();
            assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(order).startsWith("high");
        } finally {
            horae.close();
        }
    }

    @Test
    void rejectsInvalidBackpressureConfiguration() {
        org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                        DefaultHorae.builder().maxPendingExecutions(0).build())
                .isInstanceOf(io.github.thanostsiamis.horae.api.HoraeException.class)
                .hasMessageContaining("maxPendingExecutions");
    }
}
