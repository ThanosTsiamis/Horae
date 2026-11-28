package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.spi.OutboxRecord;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxClockTest {

    @Test
    void markPublishedUsesInjectedClock() {
        Instant t0 = Instant.parse("2026-01-01T10:00:00Z");
        InMemoryOutboxStore store = new InMemoryOutboxStore(Clock.fixed(t0, ZoneOffset.UTC));
        store.append(new OutboxRecord("r1", "topic", Map.of(), "payload", t0, null));
        store.markPublished("r1", null);
        assertThat(store.pending(10)).isEmpty();
        assertThat(store.claim(10, "node", java.time.Duration.ofSeconds(1), t0)).isEmpty();
    }
}
