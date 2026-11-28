package io.github.thanostsiamis.horae.workflow;

import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

class ContinueAsNewTest {

    @Test
    void resetsHistoryAndCarriesStateIntoNewExecution() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        Checkpointer oldExecution = new Checkpointer(store, "old-execution");
        oldExecution.checkpoint("step-1", () -> "discarded", String.class);
        oldExecution.checkpoint("step-2", () -> 42, Integer.class);

        ContinueAsNew.Continuation continuation = ContinueAsNew.continueAsNew(
                store, "old-execution", Map.of("cursor", "row-99"));

        assertThat(continuation.previousExecutionId()).isEqualTo("old-execution");
        assertThat(continuation.executionId()).isNotEqualTo("old-execution");
        assertThat(continuation.generation()).isEqualTo(1);
        assertThat(continuation.carriedState()).containsEntry("cursor", "row-99");
        assertThat(store.load("old-execution", "step-1")).isEmpty();
        assertThat(store.load("old-execution", "step-2")).isEmpty();
        assertThat(store.load("old-execution", ContinueAsNew.GENERATION_KEY)).isEmpty();

        Checkpointer newExecution = new Checkpointer(store, continuation.executionId());
        assertThat(newExecution.checkpoint("cursor", () -> "wrong", String.class)).isEqualTo("row-99");
        assertThat(ContinueAsNew.generation(store, continuation.executionId())).isEqualTo(1);
    }

    @Test
    void generationIncrementsAcrossSuccessiveContinuations() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        String current = "generation-chain";

        for (int expected = 1; expected <= 3; expected++) {
            ContinueAsNew.Continuation next = ContinueAsNew.continueAsNew(
                    store, current, Map.of("iteration", expected));
            assertThat(next.generation()).isEqualTo(expected);
            current = next.executionId();
            assertThat(ContinueAsNew.generation(store, current)).isEqualTo(expected);
        }
    }

    @Test
    void acceptsJobExecutionContextOverload() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();

        ContinueAsNew.Continuation continuation = ContinueAsNew.continueAsNew(
                store, TestContexts.context("from-context"), Map.of("key", "value"));

        Checkpointer carried = new Checkpointer(store, continuation.executionId());
        assertThat(carried.checkpoint("key", () -> "unexpected", String.class)).isEqualTo("value");
    }
}
