package io.github.thanostsiamis.horae.api.spi;

import java.util.Map;

/** Bridge to RabbitMQ/Kafka or any other event transport. */
public interface EventPublisher extends AutoCloseable {

    void publish(String topic, Map<String, String> headers, String payload);

    @Override
    default void close() {
    }
}
