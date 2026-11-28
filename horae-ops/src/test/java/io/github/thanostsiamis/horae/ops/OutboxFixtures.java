package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.spi.OutboxRecord;

import java.time.Instant;
import java.util.Map;

final class OutboxFixtures {
    private OutboxFixtures() {
    }

    static OutboxRecord record(String id, int offsetSeconds) {
        return new OutboxRecord(id, "topic-" + id, Map.of("trace", "t-" + id), "payload-" + id,
                Instant.parse("2026-01-01T00:00:00Z").plusSeconds(offsetSeconds), null);
    }
}
