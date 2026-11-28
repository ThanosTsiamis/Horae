package io.github.thanostsiamis.horae.workflow;

import java.util.Map;
import java.util.Set;

/** Outcome of one workflow execution. */
public sealed interface WorkflowResult permits WorkflowResult.Completed, WorkflowResult.Failed {

    boolean succeeded();

    Map<String, Object> results();

    /** Returns the results or throws an exception describing the first failed step. */
    default Map<String, Object> orThrow() {
        if (this instanceof Failed failed) {
            throw new WorkflowExecutionException(
                    failed.stepId(), failed.cause(), failed.skippedSteps());
        }
        return results();
    }

    record Completed(Map<String, Object> results) implements WorkflowResult {

        public Completed {
            results = Map.copyOf(results);
        }

        @Override
        public boolean succeeded() {
            return true;
        }
    }

    /** A step failed; its transitive dependents were skipped. */
    record Failed(String stepId, Throwable cause, Set<String> skippedSteps,
                  Map<String, Object> results) implements WorkflowResult {

        public Failed {
            java.util.Objects.requireNonNull(stepId, "stepId");
            java.util.Objects.requireNonNull(cause, "cause");
            skippedSteps = Set.copyOf(skippedSteps);
            results = Map.copyOf(results);
        }

        @Override
        public boolean succeeded() {
            return false;
        }
    }
}
