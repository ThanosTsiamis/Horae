package io.github.thanostsiamis.horae.workflow;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;

import static org.assertj.core.api.Assertions.assertThat;

class DurableTimerTest {

    @Test
    void competingInstancesFreezeOneDeadline() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        DurableTimer early = new DurableTimer(store, "race-exec", "wait",
                Clock.systemUTC(), Instant.parse("2026-01-01T00:01:00Z"));
        DurableTimer late = new DurableTimer(store, "race-exec", "wait",
                Clock.systemUTC(), Instant.parse("2026-01-01T02:00:00Z"));
        assertThat(early.deadline()).isEqualTo(late.deadline());
        assertThat(new DurableTimer(store, "race-exec", "wait",
                Clock.systemUTC(), Instant.parse("2030-01-01T00:00:00Z")).deadline())
                .isEqualTo(early.deadline());
    }

    @Test
    void freezesDeadlineAcrossRestart() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        Instant start = Instant.parse("2026-03-01T12:00:00Z");
        Clock firstClock = Clock.fixed(start, ZoneOffset.UTC);
        Clock laterClock = Clock.fixed(start.plusSeconds(3_600), ZoneOffset.UTC);

        DurableTimer beforeRestart = new DurableTimer(store, "execution-1", "wait-step",
                firstClock, Duration.ofHours(1));
        Instant deadline = beforeRestart.deadline();

        DurableTimer afterRestart = new DurableTimer(store, "execution-1", "wait-step",
                laterClock, Duration.ofSeconds(1));
        assertThat(afterRestart.deadline()).isEqualTo(deadline).isEqualTo(start.plusSeconds(3_600));
        assertThat(afterRestart.isExpired()).isTrue();
        assertThat(afterRestart.remaining()).isEqualTo(Duration.ZERO);
    }

    @Test
    void deadlineIsPersistedInCheckpointStore() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        Instant start = Instant.parse("2026-03-01T12:00:00Z");
        Clock clock = Clock.fixed(start, ZoneOffset.UTC);
        DurableTimer timer = new DurableTimer(store, "execution-2", "timer-a",
                clock, Duration.ofMinutes(5));

        timer.deadline();

        assertThat(store.loadString("execution-2", "durable-timer:timer-a"))
                .contains(start.plusSeconds(300).toString());
    }

    @Test
    void waitsUntilDeadlineUsingRealClock() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        DurableTimer timer = new DurableTimer(store, "execution-3", "short-wait",
                Duration.ofMillis(40));

        long started = System.nanoTime();
        timer.await();
        long elapsed = Duration.ofNanos(System.nanoTime() - started).toMillis();

        assertThat(timer.isExpired()).isTrue();
        assertThat(elapsed).isGreaterThanOrEqualTo(30L).isLessThan(1_000L);
    }

    @Test
    void alreadyExpiredTimerReturnsImmediately() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        Instant past = Instant.parse("2020-01-01T00:00:00Z");
        DurableTimer timer = new DurableTimer(store, "execution-4", "past",
                Clock.systemUTC(), past);

        long started = System.nanoTime();
        timer.await();
        long elapsed = Duration.ofNanos(System.nanoTime() - started).toMillis();

        assertThat(elapsed).isLessThan(100L);
        assertThat(timer.remaining()).isEqualTo(Duration.ZERO);
    }

    @Test
    void independentTimerIdsDoNotCollide() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        Instant start = Instant.parse("2026-03-01T12:00:00Z");
        Clock clock = Clock.fixed(start, ZoneOffset.UTC);

        new DurableTimer(store, "execution-5", "a", clock, Duration.ofSeconds(1)).deadline();
        new DurableTimer(store, "execution-5", "b", clock, Duration.ofSeconds(2)).deadline();

        assertThat(store.size()).isEqualTo(2);
        assertThat(new DurableTimer(store, "execution-5", "a", clock, Duration.ofSeconds(9))
                .deadline()).isEqualTo(start.plusSeconds(1));
        assertThat(new DurableTimer(store, "execution-5", "b", clock, Duration.ofSeconds(9))
                .deadline()).isEqualTo(start.plusSeconds(2));
    }
}
