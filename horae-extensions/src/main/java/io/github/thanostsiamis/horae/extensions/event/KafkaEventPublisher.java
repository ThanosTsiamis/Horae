package io.github.thanostsiamis.horae.extensions.event;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.EventPublisher;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Properties;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * Kafka publisher using an idempotent producer and a blocking ack per send, with a
 * bounded retry loop. Message keys can be taken from a header so retries/dedup work.
 */
public final class KafkaEventPublisher implements EventPublisher {

    private final KafkaSender sender;
    private final String keyHeader;
    private final int maxAttempts;
    private final long ackTimeoutMillis;

    KafkaEventPublisher(KafkaSender sender, String keyHeader, int maxAttempts, Duration ackTimeout) {
        this.sender = sender;
        this.keyHeader = keyHeader;
        this.maxAttempts = maxAttempts;
        this.ackTimeoutMillis = ackTimeout.toMillis();
    }

    /** Package-private seam used by tests; production uses {@link #builder(String)}. */
    KafkaEventPublisher(KafkaSender sender) {
        this(sender, null, 3, Duration.ofSeconds(5));
    }

    public static Builder builder(String bootstrapServers) {
        return new Builder(bootstrapServers);
    }

    /**
     * @deprecated the target topic is supplied to {@link #publish(String, java.util.Map, String)}.
     *             Use {@link #builder(String)}; the topic argument is ignored.
     */
    @Deprecated
    public static Builder builder(String bootstrapServers, String topic) {
        return builder(bootstrapServers);
    }

    @Override
    public void publish(String topic, Map<String, String> headers, String payload) {
        LockText.requireNotBlank(topic, "topic");
        Objects.requireNonNull(payload, "payload");
        String key = keyHeader == null || headers == null ? null : headers.get(keyHeader);
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, key, payload);
        if (headers != null) {
            headers.forEach((name, value) -> {
                if (name != null && value != null) {
                    record.headers().add(name, value.getBytes(java.nio.charset.StandardCharsets.UTF_8));
                }
            });
        }
        for (int attempt = 1; attempt <= maxAttempts; attempt++) {
            try {
                Future<RecordMetadata> acknowledgement = sender.send(record);
                acknowledgement.get(ackTimeoutMillis, TimeUnit.MILLISECONDS);
                return;
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new HoraeException("PUBLISH_FAILED", "Interrupted waiting for Kafka acknowledgement", e);
            } catch (ExecutionException | TimeoutException | RuntimeException e) {
                if (attempt == maxAttempts) {
                    throw new HoraeException("PUBLISH_FAILED",
                            "Kafka publish to " + topic + " failed after " + maxAttempts + " attempts", e);
                }
            }
        }
    }

    @Override
    public void close() {
        sender.close(Duration.ofSeconds(5));
    }

    /** All broker settings are explicit; no environment properties are consulted. */
    public static final class Builder {
        private final String bootstrapServers;
        private final Properties properties = new Properties();
        private String keyHeader;
        private int maxAttempts = 3;
        private Duration ackTimeout = Duration.ofSeconds(5);

        private Builder(String bootstrapServers) {
            this.bootstrapServers = LockText.requireNotBlank(bootstrapServers, "bootstrapServers");
        }

        public Builder property(String name, String value) {
            properties.setProperty(Objects.requireNonNull(name, "name"), Objects.requireNonNull(value, "value"));
            return this;
        }

        /** Header whose value becomes the Kafka message key, for deduplication. */
        public Builder keyHeader(String keyHeader) {
            this.keyHeader = keyHeader;
            return this;
        }

        public Builder maxAttempts(int maxAttempts) {
            if (maxAttempts < 1) {
                throw HoraeException.invalidArgument("maxAttempts must be at least 1");
            }
            this.maxAttempts = maxAttempts;
            return this;
        }

        public Builder ackTimeout(Duration ackTimeout) {
            this.ackTimeout = Objects.requireNonNull(ackTimeout, "ackTimeout");
            if (ackTimeout.isZero() || ackTimeout.isNegative()) {
                throw HoraeException.invalidArgument("ackTimeout must be positive");
            }
            return this;
        }

        public KafkaEventPublisher build() {
            properties.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            properties.putIfAbsent(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            properties.putIfAbsent(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
            properties.putIfAbsent(ProducerConfig.ACKS_CONFIG, "all");
            properties.putIfAbsent(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true);
            properties.putIfAbsent(ProducerConfig.RETRIES_CONFIG, 0);
            Producer<String, String> producer = new KafkaProducer<>(properties);
            KafkaSender sender = new KafkaSender() {
                @Override
                public Future<RecordMetadata> send(ProducerRecord<String, String> record) {
                    return producer.send(record);
                }

                @Override
                public void close(Duration timeout) {
                    producer.close(timeout);
                }
            };
            return new KafkaEventPublisher(sender, keyHeader, maxAttempts, ackTimeout);
        }
    }
}
