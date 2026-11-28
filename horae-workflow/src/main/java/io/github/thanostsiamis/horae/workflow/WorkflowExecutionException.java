package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.HoraeException;

import java.util.Set;

/** Thrown by {@link WorkflowResult#orThrow()} when a workflow step failed. */
public final class WorkflowExecutionException extends HoraeException {

    private final String stepId;
    private final Set<String> skippedSteps;

    public WorkflowExecutionException(String stepId, Throwable cause, Set<String> skippedSteps) {
        super("WORKFLOW_STEP_FAILED", "workflow step '" + stepId + "' failed: " + cause, cause);
        this.stepId = stepId;
        this.skippedSteps = Set.copyOf(skippedSteps);
    }

    public String stepId() {
        return stepId;
    }

    public Set<String> skippedSteps() {
        return skippedSteps;
    }
}
