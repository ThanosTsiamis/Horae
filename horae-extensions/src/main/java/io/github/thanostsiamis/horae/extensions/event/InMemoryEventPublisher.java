package io.github.thanostsiamis.horae.extensions.event;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.EventPublisher;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CopyOnWriteArrayList;

/** Records published events in memory for tests and local development. */
public final class InMemoryEventPublisher implements EventPublisher {

    public record PublishedEvent(String topic, Map<String, String> headers, String payload) {
        public PublishedEvent {
            Objects.requireNonNull(topic, "topic");
            Objects.requireNonNull(payload, "payload");
            headers = headers == null ? Map.of() : Map.copyOf(headers);
        }
    }

    private final List<PublishedEvent> events = new CopyOnWriteArrayList<>();

    @Override
    public void publish(String topic, Map<String, String> headers, String payload) {
        if (topic == null || topic.isBlank()) {
            throw HoraeException.invalidArgument("topic must not be blank");
        }
        Objects.requireNonNull(payload, "payload");
        events.add(new PublishedEvent(topic, headers, payload));
    }

    public List<PublishedEvent> events() {
        return List.copyOf(events);
    }

    public int count() {
        return events.size();
    }

    public void clear() {
        events.clear();
    }
}
