package io.github.thanostsiamis.horae.workflow;

import org.junit.jupiter.api.Test;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class CheckpointTest {

    private record Payload(String label, int count) implements Serializable {
    }

    @Test
    void twoEnginesSharingAStoreCannotRunTheSameStepTwice() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        AtomicInteger calls = new AtomicInteger();
        Checkpointer first = new Checkpointer(store, "same-execution");
        Checkpointer second = new Checkpointer(store, "same-execution");

        String a = first.checkpoint("charge", () -> {
            calls.incrementAndGet();
            return "charge-1";
        }, String.class);
        String b = second.checkpoint("charge", () -> {
            calls.incrementAndGet();
            return "charge-2";
        }, String.class);

        assertThat(a).isEqualTo(b);
        assertThat(calls.get()).isEqualTo(1);
    }

    @Test
    void replaysStoredResultWithoutRunningStepAgain() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        AtomicInteger calls = new AtomicInteger();
        Checkpointer first = new Checkpointer(store, "execution-1");
        Checkpointer afterRestart = new Checkpointer(store, "execution-1");

        String value = first.checkpoint("step-a", () -> {
            calls.incrementAndGet();
            return "result";
        }, String.class);
        String replayed = afterRestart.checkpoint("step-a", () -> {
            calls.incrementAndGet();
            return "different";
        }, String.class);

        assertThat(value).isEqualTo("result");
        assertThat(replayed).isEqualTo("result");
        assertThat(calls.get()).isEqualTo(1);
        assertThat(first.isCompleted("step-a")).isTrue();
    }

    @Test
    void differentExecutionsHaveIndependentCheckpoints() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        AtomicInteger calls = new AtomicInteger();

        String one = new Checkpointer(store, "execution-1").checkpoint("step", () -> {
            calls.incrementAndGet();
            return "one";
        }, String.class);
        String two = new Checkpointer(store, "execution-2").checkpoint("step", () -> {
            calls.incrementAndGet();
            return "two";
        }, String.class);

        assertThat(one).isEqualTo("one");
        assertThat(two).isEqualTo("two");
        assertThat(calls.get()).isEqualTo(2);
        assertThat(store.size()).isEqualTo(2);
    }

    @Test
    void conflictingIdempotencyKeysAreRejectedAndMatchingKeysAreNoOps() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        byte[] original = "v1".getBytes(StandardCharsets.UTF_8);

        store.save("execution", "step", original, "key-1");
        store.save("execution", "step", "ignored".getBytes(StandardCharsets.UTF_8), "key-1");
        assertThat(store.loadString("execution", "step")).contains("v1");

        assertThatThrownBy(() -> store.save("execution", "step",
                "v2".getBytes(StandardCharsets.UTF_8), "key-2"))
                .isInstanceOf(CheckpointConflictException.class)
                .hasMessageContaining("key-1");
        assertThat(store.loadString("execution", "step")).contains("v1");
    }

    @Test
    void codecRoundTripsCommonTypesAndSerializableRecords() {
        JavaCheckpointCodec codec = JavaCheckpointCodec.INSTANCE;
        Instant instant = Instant.parse("2026-02-03T04:05:06Z");

        assertThat(codec.decode(codec.encode("hello"), String.class)).isEqualTo("hello");
        assertThat(codec.decode(codec.encode(42), Integer.class)).isEqualTo(42);
        assertThat(codec.decode(codec.encode(instant), Instant.class)).isEqualTo(instant);
        assertThat(codec.decode(codec.encode(Duration.ofSeconds(7)), Duration.class))
                .isEqualTo(Duration.ofSeconds(7));
        assertThat(codec.decode(codec.encode(new Payload("batch", 3)), Payload.class))
                .isEqualTo(new Payload("batch", 3));
        assertThat(codec.decode(codec.encode(new byte[]{1, 2, 3}), byte[].class))
                .containsExactly(1, 2, 3);
    }

    @Test
    void storeDefensivelyCopiesCheckpointBytes() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        byte[] value = "original".getBytes(StandardCharsets.UTF_8);

        store.save("execution", "step", value, "key");
        value[0] = 'X';
        byte[] loaded = store.load("execution", "step").orElseThrow();
        loaded[0] = 'Y';

        assertThat(store.loadString("execution", "step")).contains("original");
    }

    @Test
    void replayUsesExplicitIdempotencyKey() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        Checkpointer checkpointer = new Checkpointer(store, "execution");

        String first = checkpointer.checkpoint("step", "call-1", () -> "value", String.class);
        String second = checkpointer.checkpoint("step", "call-1", () -> "other", String.class);

        assertThat(first).isEqualTo("value");
        assertThat(second).isEqualTo("value");
        assertThat(store.hasValue("execution", "step", "value".getBytes(StandardCharsets.UTF_8))).isTrue();
    }
}
