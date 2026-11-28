package io.github.thanostsiamis.horae.extensions.event;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;

import java.time.Duration;
import java.util.concurrent.Future;

/** Minimal producer seam for testing Kafka publish/confirm logic without a broker. */
interface KafkaSender {
    Future<RecordMetadata> send(ProducerRecord<String, String> record);

    void close(Duration timeout);
}
