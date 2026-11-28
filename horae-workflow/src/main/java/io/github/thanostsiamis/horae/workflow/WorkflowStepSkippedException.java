package io.github.thanostsiamis.horae.workflow;

/** Marks a step that did not run because one of its dependencies failed. */
public final class WorkflowStepSkippedException extends RuntimeException {
    public WorkflowStepSkippedException(String stepId, Throwable dependencyFailure) {
        super("step '" + stepId + "' skipped after dependency failure", dependencyFailure);
    }
}
