package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.JobSpec;
import io.github.thanostsiamis.horae.api.control.ScheduleSpec;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

class DeclarativeSchedulerTest {

    private static StoredSchedule definition(String handler, String scheduleId) {
        JobSpec job = new JobSpec(JobId.of(handler), handler, null, null, null,
                1, io.github.thanostsiamis.horae.api.OverlapPolicy.FORBID, 1, 5, null);
        ScheduleSpec schedule = ScheduleSpec.fixedRate(ScheduleId.of(scheduleId),
                Duration.ZERO, Duration.ofMillis(30), MisfirePolicy.SKIP);
        return new StoredSchedule(job, schedule, true);
    }

    @Test
    void publishedDefinitionRunsAndSurvivesRestart() throws Exception {
        InMemoryDefinitionStore definitions = new InMemoryDefinitionStore();
        InMemoryJobHandlerRegistry handlers = new InMemoryJobHandlerRegistry();
        AtomicInteger runs = new AtomicInteger();
        CountDownLatch latch = new CountDownLatch(2);
        handlers.register("health", context -> {
            runs.incrementAndGet();
            latch.countDown();
        });

        DefaultHorae horae = DefaultHorae.builder().tickInterval(Duration.ofMillis(10)).build();
        horae.start();
        try {
            DeclarativeScheduler scheduler = new DeclarativeScheduler(horae, definitions, handlers);
            scheduler.publish(definition("health", "stored-health"));
            assertThat(latch.await(3, TimeUnit.SECONDS)).isTrue();

            // Simulate a restart: same store and registry, new scheduler.
            DeclarativeScheduler restarted = new DeclarativeScheduler(horae, definitions, handlers);
            assertThat(restarted.loadAll()).isEqualTo(1);
            assertThat(restarted.listActiveCount()).isEqualTo(1);
        } finally {
            horae.close();
        }
    }

    @Test
    void unpublishCancelsTheSchedule() throws Exception {
        InMemoryDefinitionStore definitions = new InMemoryDefinitionStore();
        InMemoryJobHandlerRegistry handlers = new InMemoryJobHandlerRegistry();
        AtomicInteger runs = new AtomicInteger();
        handlers.register("tick", context -> runs.incrementAndGet());
        DefaultHorae horae = DefaultHorae.builder().tickInterval(Duration.ofMillis(10)).build();
        horae.start();
        try {
            DeclarativeScheduler scheduler = new DeclarativeScheduler(horae, definitions, handlers);
            ScheduleId id = scheduler.publish(definition("tick", "stored-tick"));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (runs.get() == 0 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(runs.get()).isGreaterThan(0);
            scheduler.unpublish(id);
            Thread.sleep(100); // let an already-claimed execution finish
            int atCancel = runs.get();
            Thread.sleep(150);
            assertThat(runs.get()).isEqualTo(atCancel);
        } finally {
            horae.close();
        }
    }

    @Test
    void unknownHandlerIsRejected() {
        InMemoryDefinitionStore definitions = new InMemoryDefinitionStore();
        InMemoryJobHandlerRegistry handlers = new InMemoryJobHandlerRegistry();
        DefaultHorae horae = DefaultHorae.builder().build();
        try {
            DeclarativeScheduler scheduler = new DeclarativeScheduler(horae, definitions, handlers);
            org.assertj.core.api.Assertions.assertThatThrownBy(() ->
                            scheduler.publish(definition("missing", "stored-missing")))
                    .isInstanceOf(io.github.thanostsiamis.horae.api.HoraeException.class)
                    .hasMessageContaining("handler");
        } finally {
            horae.close();
        }
    }
}
