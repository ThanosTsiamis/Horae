package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.spi.EventPublisher;
import io.github.thanostsiamis.horae.api.spi.OutboxRecord;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

class OutboxRelayTest {

    private static final class RecordingPublisher implements EventPublisher {
        private final List<String> published = new CopyOnWriteArrayList<>();
        private volatile boolean failBadTopic;

        @Override
        public void publish(String topic, Map<String, String> headers, String payload) {
            if (failBadTopic && topic.equals("bad")) {
                throw new IllegalStateException("broker down");
            }
            published.add(topic + ":" + payload + ":" + headers.get("trace"));
        }
    }

    @Test
    void drainsPendingRecordsAndMarksThemPublished() {
        InMemoryOutboxStore store = new InMemoryOutboxStore();
        for (int i = 0; i < 3; i++) {
            store.append(OutboxFixtures.record("r" + i, i));
        }
        RecordingPublisher publisher = new RecordingPublisher();
        OutboxRelay relay = new OutboxRelay(store, publisher, "node-1", 10,
                Duration.ofMillis(10), Duration.ofSeconds(10));
        try {
            assertThat(relay.runOnce()).isEqualTo(3);
            assertThat(publisher.published).containsExactly(
                    "topic-r0:payload-r0:t-r0", "topic-r1:payload-r1:t-r1", "topic-r2:payload-r2:t-r2");
            assertThat(store.pending(10)).isEmpty();
            assertThat(relay.runOnce()).isZero();
            assertThat(relay.publishedCount()).isEqualTo(3);
            assertThat(relay.failureCount()).isZero();
        } finally {
            relay.close();
        }
    }

    @Test
    void publisherFailureLeavesRecordPendingForRetry() throws Exception {
        InMemoryOutboxStore store = new InMemoryOutboxStore();
        store.append(new OutboxRecord("bad", "bad", Map.of(), "boom",
                OutboxFixtures.record("bad", 0).createdAt(), null));
        store.append(OutboxFixtures.record("good", 1));
        RecordingPublisher publisher = new RecordingPublisher();
        publisher.failBadTopic = true;
        OutboxRelay relay = new OutboxRelay(store, publisher, "node-1", 10,
                Duration.ofMillis(10), Duration.ofMillis(100));
        try {
            assertThat(relay.runOnce()).isEqualTo(1);
            assertThat(publisher.published).hasSize(1);
            // The failed record stays unpublished but under an active lease, so it
            // is hidden from pending() until the lease expires.
            assertThat(store.find("bad").orElseThrow().pending()).isTrue();
            assertThat(store.pending(10)).isEmpty();
            assertThat(relay.failureCount()).isEqualTo(1);
            assertThat(relay.lastFailure()).isInstanceOf(IllegalStateException.class);

            publisher.failBadTopic = false;
            Thread.sleep(150);
            assertThat(relay.runOnce()).isEqualTo(1);
            assertThat(store.pending(10)).isEmpty();
            assertThat(publisher.published).hasSize(2);
        } finally {
            relay.close();
        }
    }

    @Test
    void twoRelaysOnOneStoreDoNotDuplicateWork() throws Exception {
        InMemoryOutboxStore store = new InMemoryOutboxStore();
        for (int i = 0; i < 20; i++) {
            store.append(OutboxFixtures.record("r" + i, i));
        }
        RecordingPublisher publisher = new RecordingPublisher();
        OutboxRelay a = new OutboxRelay(store, publisher, "node-a", 10,
                Duration.ofMillis(10), Duration.ofSeconds(10));
        OutboxRelay b = new OutboxRelay(store, publisher, "node-b", 10,
                Duration.ofMillis(10), Duration.ofSeconds(10));
        ExecutorService pool = Executors.newFixedThreadPool(2);
        try {
            Future<Integer> first = pool.submit(a::runOnce);
            Future<Integer> second = pool.submit(b::runOnce);
            assertThat(first.get() + second.get()).isEqualTo(20);
            assertThat(publisher.published).hasSize(20).doesNotHaveDuplicates();
            assertThat(store.pending(10)).isEmpty();
        } finally {
            pool.shutdownNow();
            a.close();
            b.close();
        }
    }

    @Test
    void startedRelayDrainsAndStopsCleanly() throws Exception {
        InMemoryOutboxStore store = new InMemoryOutboxStore();
        store.append(OutboxFixtures.record("a", 1));
        store.append(OutboxFixtures.record("b", 2));
        RecordingPublisher publisher = new RecordingPublisher();
        OutboxRelay relay = new OutboxRelay(store, publisher, "node-1", 10,
                Duration.ofMillis(10), Duration.ofSeconds(10));
        relay.start();
        try {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
            while (relay.publishedCount() < 2 && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            assertThat(relay.publishedCount()).isEqualTo(2);
            assertThat(store.pending(10)).isEmpty();
            assertThat(relay.isRunning()).isTrue();
        } finally {
            relay.close();
        }
        assertThat(relay.isRunning()).isFalse();
    }
}
