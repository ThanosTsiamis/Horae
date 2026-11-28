package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.JobExecutionContext;

import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * Resets a long-running workflow's checkpoint history while carrying a small
 * state payload into a brand-new execution id. The workflow body can then loop
 * without its replay log growing without bound.
 */
public final class ContinueAsNew {

    /** Checkpoint key holding the generation counter of an execution. */
    public static final String GENERATION_KEY = "_continueAsNewGeneration";

    private ContinueAsNew() {
    }

    public record Continuation(String previousExecutionId,
                               String executionId,
                               int generation,
                               Map<String, Object> carriedState) {

        public Continuation {
            carriedState = Map.copyOf(carriedState);
        }
    }

    public static int generation(CheckpointStore store, String executionId) {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(executionId, "executionId");
        Checkpointer checkpointer = new Checkpointer(store, executionId);
        return checkpointer.isCompleted(GENERATION_KEY)
                ? checkpointer.checkpoint(GENERATION_KEY, () -> 0, Integer.class)
                : 0;
    }

    public static Continuation continueAsNew(CheckpointStore store, String executionId,
                                             Map<String, Object> carriedState) {
        Objects.requireNonNull(store, "store");
        Objects.requireNonNull(executionId, "executionId");
        Objects.requireNonNull(carriedState, "carriedState");
        int nextGeneration = generation(store, executionId) + 1;
        String newExecutionId = UUID.randomUUID().toString();
        store.clear(executionId);
        Checkpointer next = new Checkpointer(store, newExecutionId);
        next.seed(GENERATION_KEY, nextGeneration, next.defaultIdempotencyKey(GENERATION_KEY));
        carriedState.forEach((key, value) ->
                next.seed(key, value, next.defaultIdempotencyKey(key)));
        return new Continuation(executionId, newExecutionId, nextGeneration, carriedState);
    }

    public static Continuation continueAsNew(CheckpointStore store,
                                             JobExecutionContext context,
                                             Map<String, Object> carriedState) {
        Objects.requireNonNull(context, "context");
        return continueAsNew(store, context.executionId().toString(), carriedState);
    }
}
