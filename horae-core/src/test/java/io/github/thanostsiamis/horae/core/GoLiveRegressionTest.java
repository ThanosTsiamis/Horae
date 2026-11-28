package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.JobSpec;
import io.github.thanostsiamis.horae.api.control.ScheduleSpec;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.spi.Claim;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class GoLiveRegressionTest {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");

    @Test
    void releasedClaimKeepsItsFireTime() {
        InMemoryJobStore store = new InMemoryJobStore();
        JobDefinition job = JobDefinition.named("j").running(c -> {}).build();
        store.register(new io.github.thanostsiamis.horae.api.spi.Registration(job,
                Once.at(ScheduleId.of("s"), T0), MisfirePolicy.SKIP, T0));
        Claim claim = store.claimDue(T0.plusSeconds(1), Duration.ofSeconds(30), 10).get(0);

        store.release(claim);

        assertThat(store.state(claim.scheduleId()).owner()).isNull();
        assertThat(store.state(claim.scheduleId()).nextFireAt()).isEqualTo(T0);
    }

    @Test
    void declarativeChangesReachAnAlreadyRunningPod() {
        InMemoryDefinitionStore definitions = new InMemoryDefinitionStore();
        InMemoryJobHandlerRegistry handlers = new InMemoryJobHandlerRegistry();
        handlers.register("h", context -> {});
        Horae horae = DefaultHorae.builder().build();
        try {
            DeclarativeScheduler podA = new DeclarativeScheduler(horae, definitions, handlers);
            DeclarativeScheduler podB = new DeclarativeScheduler(horae, definitions, handlers);
            podA.start();
            podB.start();
            JobSpec spec = new JobSpec(JobId.of("h"), "h", null, null, null, 1,
                    io.github.thanostsiamis.horae.api.OverlapPolicy.FORBID, 1, 5, List.of());
            ScheduleId id = podA.publish(new StoredSchedule(spec,
                    ScheduleSpec.once(ScheduleId.of("declared"), T0.plusSeconds(60), MisfirePolicy.SKIP), true));

            assertThat(podB.listActiveCount()).isZero();
            assertThat(podB.refresh()).isEqualTo(1);
            assertThat(podB.listActiveCount()).isEqualTo(1);

            podA.unpublish(id);
            assertThat(podB.refresh()).isZero();
            assertThat(podB.listActiveCount()).isZero();
            podA.close();
            podB.close();
        } finally {
            horae.close();
        }
    }

    @Test
    void anyFailedShardWinsTheRetryDecision() throws Exception {
        InMemoryJobStore store = new InMemoryJobStore();
        DefaultHorae horae = DefaultHorae.builder().store(store).tickInterval(Duration.ofMillis(10)).build();
        horae.start();
        try {
            AtomicInteger runs = new AtomicInteger();
            JobDefinition job = JobDefinition.named("shards")
                    .running(context -> {
                        runs.incrementAndGet();
                        if (context.shardIndex() == 1) {
                            throw new IllegalStateException("bad shard");
                        }
                    })
                    .withRetry(io.github.thanostsiamis.horae.api.RetryPolicy.fixed(Duration.ofSeconds(5), 2))
                    .shards(2)
                    .build();
            ScheduleId id = horae.schedule(job,
                    Once.at(ScheduleId.of("shard-retry"), Instant.now().plusSeconds(60)), MisfirePolicy.SKIP);
            horae.handle(id).triggerNow();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while ((runs.get() < 2 || store.state(id).consecutiveFailures() == 0)
                    && System.nanoTime() < deadline) {
                Thread.sleep(20);
            }
            assertThat(runs.get()).isEqualTo(2);
            assertThat(store.state(id).consecutiveFailures()).isEqualTo(1);
        } finally {
            horae.close();
        }
    }

    @Test
    void replayHonoursNotBefore() {
        InMemoryFailureStore failures = new InMemoryFailureStore();
        failures.deadLetter(new DeadLetterEntry("d", JobId.of("j"), ScheduleId.of("s"), "key",
                "boom", 2, "MAX_ATTEMPTS", T0, T0.plusSeconds(60), ""));
        Horae horae = DefaultHorae.builder().failureStore(failures).build();
        try {
            horae.schedule(JobDefinition.named("j").running(c -> {}).build(),
                    Once.at(ScheduleId.of("s"), T0.plusSeconds(120)), MisfirePolicy.SKIP);
            Instant notBefore = T0.plusSeconds(30);
            var result = horae.replay("d", notBefore);
            assertThat(result.notBefore()).isEqualTo(notBefore);
            assertThat(horae.handle(ScheduleId.of("s")).info().nextFireAt()).isEqualTo(notBefore);
        } finally {
            horae.close();
        }
    }
}
