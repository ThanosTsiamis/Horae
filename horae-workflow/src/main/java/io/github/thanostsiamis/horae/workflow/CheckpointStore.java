package io.github.thanostsiamis.horae.workflow;

import java.util.Optional;

/**
 * Durable key/value store for replayable step results and timer deadlines.
 *
 * <p>Implementations must treat {@code (executionId, stepId)} as one slot:
 * {@link #save} is idempotent for the same idempotency key and must not silently
 * replace a value written under a different key. That is what makes a replay
 * deterministic and survives a process restart.</p>
 */
public interface CheckpointStore extends AutoCloseable {

    Optional<byte[]> load(String executionId, String stepId);

    void save(String executionId, String stepId, byte[] value, String idempotencyKey);

    /** Drops every checkpoint of one execution, used by continue-as-new. */
    default void clear(String executionId) {
        throw new UnsupportedOperationException(
                "checkpoint store does not support history reset: " + getClass().getName());
    }

    @Override
    default void close() {
    }
}
