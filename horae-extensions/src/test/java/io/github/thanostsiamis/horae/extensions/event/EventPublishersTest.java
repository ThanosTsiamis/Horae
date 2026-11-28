package io.github.thanostsiamis.horae.extensions.event;

import com.rabbitmq.client.AMQP;
import io.github.thanostsiamis.horae.api.HoraeException;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Future;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class EventPublishersTest {

    @Test
    void inMemoryPublisherRecordsTopicsHeadersAndPayloads() {
        InMemoryEventPublisher publisher = new InMemoryEventPublisher();
        publisher.publish("orders", Map.of("trace", "abc"), "hello");
        publisher.publish("orders", Map.of(), "world");

        assertThat(publisher.count()).isEqualTo(2);
        assertThat(publisher.events().getFirst().topic()).isEqualTo("orders");
        assertThat(publisher.events().getFirst().headers()).containsEntry("trace", "abc");
        assertThat(publisher.events().getFirst().payload()).isEqualTo("hello");
        assertThatThrownBy(() -> publisher.events().getFirst().headers().put("x", "y"))
                .isInstanceOf(UnsupportedOperationException.class);
        publisher.clear();
        assertThat(publisher.count()).isZero();
    }

    @Test
    void kafkaPublisherSendsKeyHeadersAndPayload() {
        RecordingKafkaSender sender = new RecordingKafkaSender(0);
        KafkaEventPublisher publisher = new KafkaEventPublisher(sender, "horae.events",
                "idempotencyKey", 3, Duration.ofSeconds(5));

        publisher.publish("orders", Map.of("idempotencyKey", "key-1", "trace", "t-1"), "payload-1");

        assertThat(sender.records).hasSize(1);
        ProducerRecord<String, String> record = sender.records.getFirst();
        assertThat(record.topic()).isEqualTo("orders");
        assertThat(record.key()).isEqualTo("key-1");
        assertThat(record.value()).isEqualTo("payload-1");
        assertThat(record.headers().lastHeader("trace").value())
                .isEqualTo("t-1".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void kafkaPublisherRetriesFailedAcknowledgementsWithinBound() {
        RecordingKafkaSender sender = new RecordingKafkaSender(2);
        KafkaEventPublisher publisher = new KafkaEventPublisher(sender, "horae.events");

        publisher.publish("orders", Map.of(), "payload");
        assertThat(sender.records).hasSize(3);

        RecordingKafkaSender alwaysFailing = new RecordingKafkaSender(10);
        KafkaEventPublisher failing = new KafkaEventPublisher(alwaysFailing, "horae.events");
        assertThatThrownBy(() -> failing.publish("orders", Map.of(), "payload"))
                .isInstanceOf(HoraeException.class)
                .hasFieldOrPropertyWithValue("code", "PUBLISH_FAILED");
        assertThat(alwaysFailing.records).hasSize(3);
        failing.close();
        assertThat(alwaysFailing.closed).isTrue();
    }

    @Test
    void rabbitPublisherUsesConfirmAndReconnectsOnFailedConfirm() throws Exception {
        AtomicInteger remainingFailures = new AtomicInteger();
        List<RecordingAmqpChannel> channels = new ArrayList<>();
        var supplier = (java.util.function.Supplier<RabbitMqEventPublisher.AmqpChannel>) () -> {
            int failures = remainingFailures.getAndUpdate(n -> Math.max(0, n - 1)) > 0 ? 1 : 0;
            RecordingAmqpChannel channel = new RecordingAmqpChannel(failures);
            channels.add(channel);
            return channel;
        };
        java.util.function.Supplier<RabbitMqEventPublisher> newPublisher = () -> new RabbitMqEventPublisher(supplier, "horae.exchange",
                topic -> "queue." + topic, 3, Duration.ofMillis(10));

        RabbitMqEventPublisher publisher = newPublisher.get();
        publisher.publish("orders", Map.of("trace", "abc"), "hello");
        assertThat(channels).hasSize(1);
        assertThat(channels.getFirst().confirmsEnabled).isTrue();
        assertThat(channels.getFirst().routingKeys).containsExactly("queue.orders");
        assertThat(channels.getFirst().bodies.getFirst()).isEqualTo("hello".getBytes(StandardCharsets.UTF_8));
        assertThat(channels.getFirst().properties.getHeaders()).containsEntry("trace", "abc");
        publisher.close();

        remainingFailures.set(1);
        RabbitMqEventPublisher retrying = newPublisher.get();
        retrying.publish("orders", Map.of(), "again");
        assertThat(channels).hasSize(3); // one failed confirm, then success on a fresh channel
        assertThat(channels.getLast().bodies).containsExactly("again".getBytes(StandardCharsets.UTF_8));
        retrying.close();

        remainingFailures.set(10);
        RabbitMqEventPublisher failing = newPublisher.get();
        assertThatThrownBy(() -> failing.publish("orders", Map.of(), "doomed"))
                .isInstanceOf(HoraeException.class)
                .hasFieldOrPropertyWithValue("code", "PUBLISH_FAILED");
        assertThat(channels).hasSize(6); // bounded: exactly three attempts
    }

    private static final class RecordingKafkaSender implements KafkaSender {
        private final int failures;
        private final List<ProducerRecord<String, String>> records = new ArrayList<>();
        private boolean closed;

        private RecordingKafkaSender(int failures) {
            this.failures = failures;
        }

        @Override
        public Future<RecordMetadata> send(ProducerRecord<String, String> record) {
            records.add(record);
            if (records.size() <= failures) {
                return CompletableFuture.failedFuture(new TimeoutException("no ack"));
            }
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void close(Duration timeout) {
            closed = true;
        }
    }

    private static final class RecordingAmqpChannel implements RabbitMqEventPublisher.AmqpChannel {
        private final int failedConfirms;
        private final List<String> routingKeys = new ArrayList<>();
        private final List<byte[]> bodies = new ArrayList<>();
        private AMQP.BasicProperties properties;
        private boolean confirmsEnabled;
        private boolean closed;
        private int confirmCount;

        private RecordingAmqpChannel(int failedConfirms) {
            this.failedConfirms = failedConfirms;
        }

        @Override
        public void enableConfirms() throws IOException {
            confirmsEnabled = true;
        }

        @Override
        public void publish(String exchange, String routingKey, AMQP.BasicProperties props, byte[] body) {
            assertThat(exchange).isEqualTo("horae.exchange");
            routingKeys.add(routingKey);
            bodies.add(body);
            properties = props;
        }

        @Override
        public void awaitConfirms(long timeoutMillis) throws TimeoutException {
            confirmCount++;
            if (confirmCount <= failedConfirms) {
                throw new TimeoutException("confirm failed");
            }
        }

        @Override
        public void close() {
            closed = true;
        }
    }
}
