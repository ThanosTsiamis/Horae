package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.JobExecutionContext;

import java.util.Map;
import java.util.Optional;
import java.util.function.Supplier;

/** Input given to a step: only the results of its declared dependencies are visible. */
public final class StepContext {

    private final String executionId;
    private final JobExecutionContext jobContext;
    private final String stepId;
    private final Map<String, Object> results;
    private final Checkpointer checkpointer;

    public StepContext(String executionId,
                       JobExecutionContext jobContext,
                       String stepId,
                       Map<String, Object> results,
                       Checkpointer checkpointer) {
        this.executionId = java.util.Objects.requireNonNull(executionId, "executionId");
        this.jobContext = jobContext;
        this.stepId = java.util.Objects.requireNonNull(stepId, "stepId");
        this.results = Map.copyOf(results);
        this.checkpointer = checkpointer;
    }

    public String executionId() {
        return executionId;
    }

    public String stepId() {
        return stepId;
    }

    public Optional<JobExecutionContext> jobContext() {
        return Optional.ofNullable(jobContext);
    }

    /** Results of the direct dependencies, keyed by step id. Never mutable. */
    public Map<String, Object> results() {
        return results;
    }

    /** Typed result of a direct dependency, or {@code null} when it produced no value. */
    public <T> T result(String dependencyId, Class<T> type) {
        Object value = results.get(dependencyId);
        return value == null ? null : java.util.Objects.requireNonNull(type, "type").cast(value);
    }

    public <T> Optional<T> optionalResult(String dependencyId, Class<T> type) {
        return Optional.ofNullable(result(dependencyId, type));
    }

    /**
     * Replays a stored result instead of re-running the supplier. Backed by the
     * engine's {@link CheckpointStore}, if one was configured.
     */
    public <T> T checkpoint(String checkpointId, Supplier<T> step, Class<T> type) {
        if (checkpointer == null) {
            throw new IllegalStateException(
                    "no CheckpointStore configured for this workflow engine; construct WorkflowEngine with a store");
        }
        return checkpointer.checkpoint(checkpointId, step, type);
    }

    public Optional<Checkpointer> checkpointer() {
        return Optional.ofNullable(checkpointer);
    }
}
