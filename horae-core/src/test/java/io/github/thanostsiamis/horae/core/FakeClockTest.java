package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.control.RbacPolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.JobSpec;
import io.github.thanostsiamis.horae.api.control.ScheduleSpec;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class FakeClockTest {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");

    @Test
    void scheduleFiresOnlyWhenFakeClockAdvancesFiveHours() throws Exception {
        InMemoryJobStore store = new InMemoryJobStore();
        AtomicInteger runs = new AtomicInteger();
        CountDownLatch fired = new CountDownLatch(1);
        JobDefinition job = JobDefinition.named("future")
                .running(context -> {
                    runs.incrementAndGet();
                    fired.countDown();
                })
                .build();
        ScheduleId id = ScheduleId.of("future-1");
        Instant fireAt = T0.plus(Duration.ofHours(1));

        DefaultHorae early = DefaultHorae.builder()
                .store(store)
                .clock(Clock.fixed(T0, ZoneOffset.UTC))
                .tickInterval(Duration.ofMillis(10))
                .build();
        early.start();
        try {
            early.schedule(job, Once.at(id, fireAt), MisfirePolicy.FIRE_ONCE_NOW);
            Thread.sleep(150);
            assertThat(runs.get()).isZero();
            early.pause();
        } finally {
            // keep the shared store open; close at the end of the test
        }

        DefaultHorae later = DefaultHorae.builder()
                .store(store)
                .clock(Clock.fixed(T0.plus(Duration.ofHours(5)), ZoneOffset.UTC))
                .tickInterval(Duration.ofMillis(10))
                .build();
        later.start();
        try {
            later.schedule(job, Once.at(id, fireAt), MisfirePolicy.FIRE_ONCE_NOW);
            assertThat(fired.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(runs.get()).isEqualTo(1);
        } finally {
            later.close();
            early.close();
        }
    }

    @Test
    void auditTimestampsUseTheInjectedClock() {
        InMemoryAuditStore audit = new InMemoryAuditStore();
        InMemoryJobHandlerRegistry handlers = new InMemoryJobHandlerRegistry();
        handlers.register("h", context -> {});
        Horae horae = DefaultHorae.builder().clock(Clock.fixed(T0, ZoneOffset.UTC)).build();
        try {
            DeclarativeScheduler scheduler = new DeclarativeScheduler(
                    horae, new InMemoryDefinitionStore(), handlers);
            DefaultManagementApi api = new DefaultManagementApi(horae, new InMemoryDefinitionStore(),
                    scheduler, new InMemoryFailureStore(), audit, RbacPolicy.defaultPolicy(),
                    Clock.fixed(T0, ZoneOffset.UTC));
            JobSpec spec = new JobSpec(JobId.of("h"), "h", null, null, null, 1,
                    io.github.thanostsiamis.horae.api.OverlapPolicy.FORBID, 1, 5, List.of());
            api.create(Actor.system(), new StoredSchedule(spec,
                    ScheduleSpec.once(ScheduleId.of("clocked"), T0, MisfirePolicy.SKIP), true));
            assertThat(audit.list(null, null, 10))
                    .allSatisfy(event -> assertThat(event.at()).isEqualTo(T0));
        } finally {
            horae.close();
        }
    }
}
