package io.github.thanostsiamis.horae.workflow;

import java.util.Objects;
import java.util.Set;

/**
 * One typed node of a workflow DAG. The declared result type is carried through
 * {@link #body()} and recovered at runtime with the type token passed to
 * {@link StepContext#result(String, Class)}.
 */
public record WorkflowStep<T>(String id, Set<String> dependsOn, StepFunction<T> body) {

    public WorkflowStep {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(body, "body");
        Objects.requireNonNull(dependsOn, "dependsOn");
        if (id.isBlank()) {
            throw io.github.thanostsiamis.horae.api.HoraeException.invalidArgument("step id must not be blank");
        }
        dependsOn = Set.copyOf(dependsOn);
        if (dependsOn.contains(id)) {
            throw io.github.thanostsiamis.horae.api.HoraeException.invalidArgument(
                    "step '" + id + "' cannot depend on itself");
        }
    }

    public static <T> WorkflowStep<T> of(String id, StepFunction<T> body) {
        return new WorkflowStep<>(id, Set.of(), body);
    }

    public static <T> WorkflowStep<T> of(String id, Set<String> dependsOn, StepFunction<T> body) {
        return new WorkflowStep<>(id, dependsOn, body);
    }
}
