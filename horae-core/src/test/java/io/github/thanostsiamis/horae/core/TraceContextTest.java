package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.TraceContext;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

class TraceContextTest {

    @Test
    void noneIsInvalid() {
        assertThat(TraceContext.NONE.valid()).isFalse();
        assertThat(new TraceContext("4bf92f3577b34da6a3ce929d0e0e4736", "00f067aa0ba902b7", (byte) 1).valid())
                .isTrue();
    }

    @Test
    void capturedTraceReachesJobContextAndAudit() throws Exception {
        TraceContext captured = new TraceContext("4bf92f3577b34da6a3ce929d0e0e4736",
                "00f067aa0ba902b7", (byte) 1);
        InMemoryFailureStore failures = new InMemoryFailureStore();
        DefaultHorae horae = DefaultHorae.builder()
                .tickInterval(Duration.ofMillis(10))
                .traceContextProvider(() -> captured)
                .failureStore(failures)
                .build();
        try {
            horae.start();
            AtomicReference<TraceContext> seen = new AtomicReference<>();
            CountDownLatch latch = new CountDownLatch(1);
            JobDefinition job = JobDefinition.named("traced")
                    .running(context -> {
                        seen.set(context.trace());
                        latch.countDown();
                    })
                    .build();
            horae.schedule(job, FixedRate.every(ScheduleId.of("traced-1"), Duration.ofMillis(50)),
                    MisfirePolicy.SKIP);
            assertThat(latch.await(3, TimeUnit.SECONDS)).isTrue();
            assertThat(seen.get()).isEqualTo(captured);
        } finally {
            horae.close();
        }
    }

    @Test
    void deadLetterCarriesTraceId() {
        InMemoryFailureStore failures = new InMemoryFailureStore();
        failures.deadLetter(new DeadLetterEntry("d1", io.github.thanostsiamis.horae.api.JobId.of("j"),
                ScheduleId.of("s"), "key", "boom", 3, "MAX_ATTEMPTS", Instant.now(),
                Instant.now().plusSeconds(60), "trace-123"));
        assertThat(failures.findDead("d1").orElseThrow().traceId()).isEqualTo("trace-123");
    }
}
