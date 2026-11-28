package io.github.thanostsiamis.horae.workflow;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;

/** Concurrent reference implementation with the same fencing rules as a durable store. */
public final class InMemoryCheckpointStore implements CheckpointStore {

    private record Key(String executionId, String stepId) {
    }

    private record Stored(byte[] value, String idempotencyKey) {
    }

    private final ConcurrentMap<Key, Stored> values = new ConcurrentHashMap<>();

    public static InMemoryCheckpointStore create() {
        return new InMemoryCheckpointStore();
    }

    @Override
    public Optional<byte[]> load(String executionId, String stepId) {
        Objects.requireNonNull(executionId, "executionId");
        Objects.requireNonNull(stepId, "stepId");
        Stored stored = values.get(new Key(executionId, stepId));
        return stored == null ? Optional.empty() : Optional.of(stored.value().clone());
    }

    @Override
    public void save(String executionId, String stepId, byte[] value, String idempotencyKey) {
        Objects.requireNonNull(executionId, "executionId");
        Objects.requireNonNull(stepId, "stepId");
        Objects.requireNonNull(value, "value");
        Objects.requireNonNull(idempotencyKey, "idempotencyKey");
        Stored candidate = new Stored(value.clone(), idempotencyKey);
        Stored previous = values.putIfAbsent(new Key(executionId, stepId), candidate);
        if (previous != null && !previous.idempotencyKey().equals(idempotencyKey)) {
            throw new CheckpointConflictException(
                    "checkpoint '" + stepId + "' of execution '" + executionId
                            + "' was already written with idempotency key '" + previous.idempotencyKey() + "'");
        }
    }

    @Override
    public void clear(String executionId) {
        Objects.requireNonNull(executionId, "executionId");
        values.keySet().removeIf(key -> key.executionId().equals(executionId));
    }

    public int size() {
        return values.size();
    }

    public void clearAll() {
        values.clear();
    }

    /** Test/ops helper: reads a checkpoint as UTF-8 text. */
    public Optional<String> loadString(String executionId, String stepId) {
        return load(executionId, stepId).map(bytes -> new String(bytes, StandardCharsets.UTF_8));
    }

    /** Test/ops helper: compares a stored value without exposing its array. */
    public boolean hasValue(String executionId, String stepId, byte[] expected) {
        return load(executionId, stepId).filter(actual -> Arrays.equals(actual, expected)).isPresent();
    }
}
