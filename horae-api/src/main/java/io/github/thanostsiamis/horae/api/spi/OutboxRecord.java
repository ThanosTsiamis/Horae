package io.github.thanostsiamis.horae.api.spi;

import java.time.Instant;
import java.util.Map;

/** A durable event intended to be published after the business transaction commits. */
public record OutboxRecord(String id, String topic, Map<String, String> headers,
                           String payload, Instant createdAt, Instant publishedAt) {

    public OutboxRecord {
        headers = Map.copyOf(headers);
    }

    public boolean pending() {
        return publishedAt == null;
    }
}
