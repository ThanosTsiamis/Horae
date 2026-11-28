package io.github.thanostsiamis.horae.workflow;

import java.util.Objects;
import java.util.function.Supplier;

/**
 * Makes a step replayable: the first execution runs the supplier and commits its
 * result; later executions (including after a restart) return the committed value
 * without running the supplier again.
 */
public class Checkpointer {

    private static final java.util.concurrent.ConcurrentHashMap<String, Object> LOCKS =
            new java.util.concurrent.ConcurrentHashMap<>();

    private final CheckpointStore store;
    private final String executionId;
    private final CheckpointCodec codec;

    public Checkpointer(CheckpointStore store, String executionId) {
        this(store, executionId, JavaCheckpointCodec.INSTANCE);
    }

    public Checkpointer(CheckpointStore store, String executionId, CheckpointCodec codec) {
        this.store = Objects.requireNonNull(store, "store");
        this.executionId = Objects.requireNonNull(executionId, "executionId");
        this.codec = Objects.requireNonNull(codec, "codec");
    }

    public String executionId() {
        return executionId;
    }

    public <T> T checkpoint(String stepId, Supplier<T> step, Class<T> type) {
        return checkpoint(stepId, defaultIdempotencyKey(stepId), step, type);
    }

    /** Explicit key variant for callers that own their dedupe key. */
    public <T> T checkpoint(String stepId, String idempotencyKey, Supplier<T> step, Class<T> type) {
        Objects.requireNonNull(stepId, "stepId");
        Objects.requireNonNull(step, "step");
        Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        Objects.requireNonNull(type, "type");
        String slot = executionId + "#" + stepId;
        Object lock = LOCKS.computeIfAbsent(System.identityHashCode(store) + ":" + slot,
                ignored -> new Object());
        synchronized (lock) {
            return store.load(executionId, stepId)
                    .map(bytes -> codec.decode(bytes, type))
                    .orElseGet(() -> {
                        T value = Objects.requireNonNull(step.get(), "checkpoint step returned null");
                        store.save(executionId, stepId, codec.encode(value), idempotencyKey);
                        return value;
                    });
        }
    }

    public boolean isCompleted(String stepId) {
        return store.load(executionId, stepId).isPresent();
    }

    <T> void seed(String stepId, T value, String idempotencyKey) {
        store.save(executionId, stepId, codec.encode(value), idempotencyKey);
    }

    String defaultIdempotencyKey(String stepId) {
        return executionId + ":" + stepId;
    }
}
