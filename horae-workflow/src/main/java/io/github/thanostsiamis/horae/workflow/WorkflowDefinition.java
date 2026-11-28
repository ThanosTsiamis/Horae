package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.HoraeException;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;

/** Immutable, validated DAG of workflow steps. */
public record WorkflowDefinition(String name, List<WorkflowStep<?>> steps) {

    public WorkflowDefinition {
        Objects.requireNonNull(name, "name");
        Objects.requireNonNull(steps, "steps");
        if (name.isBlank()) {
            throw HoraeException.invalidArgument("workflow name must not be blank");
        }
        steps = List.copyOf(steps);
        Map<String, WorkflowStep<?>> byId = new HashMap<>();
        for (WorkflowStep<?> step : steps) {
            if (byId.put(step.id(), step) != null) {
                throw HoraeException.invalidArgument("duplicate workflow step: " + step.id());
            }
        }
        for (WorkflowStep<?> step : steps) {
            for (String dependency : step.dependsOn()) {
                if (!byId.containsKey(dependency)) {
                    throw HoraeException.invalidArgument(
                            "step '" + step.id() + "' depends on unknown step '" + dependency + "'");
                }
            }
        }
        validateAcyclic(byId);
    }

    private static void validateAcyclic(Map<String, WorkflowStep<?>> byId) {
        Map<String, Integer> indegree = new HashMap<>();
        Map<String, List<String>> dependents = new HashMap<>();
        for (WorkflowStep<?> step : byId.values()) {
            indegree.put(step.id(), step.dependsOn().size());
            for (String dependency : step.dependsOn()) {
                dependents.computeIfAbsent(dependency, ignored -> new ArrayList<>()).add(step.id());
            }
        }
        ArrayDeque<String> ready = new ArrayDeque<>();
        indegree.forEach((id, degree) -> {
            if (degree == 0) {
                ready.add(id);
            }
        });
        int visited = 0;
        while (!ready.isEmpty()) {
            String id = ready.remove();
            visited++;
            for (String dependent : dependents.getOrDefault(id, List.of())) {
                int remaining = indegree.get(dependent) - 1;
                indegree.put(dependent, remaining);
                if (remaining == 0) {
                    ready.add(dependent);
                }
            }
        }
        if (visited != byId.size()) {
            throw HoraeException.invalidArgument("workflow '" + byId.keySet() + "' contains a cycle");
        }
    }

    public static Builder named(String name) {
        return new Builder(name);
    }

    public static final class Builder {
        private final String name;
        private final Set<WorkflowStep<?>> steps = new LinkedHashSet<>();

        private Builder(String name) {
            this.name = Objects.requireNonNull(name, "name");
        }

        public <T> Builder step(String id, StepFunction<T> body) {
            return step(WorkflowStep.of(id, body));
        }

        public <T> Builder step(String id, Set<String> dependsOn, StepFunction<T> body) {
            return step(WorkflowStep.of(id, dependsOn, body));
        }

        public Builder step(WorkflowStep<?> step) {
            steps.add(Objects.requireNonNull(step, "step"));
            return this;
        }

        public WorkflowDefinition build() {
            return new WorkflowDefinition(name, List.copyOf(steps));
        }
    }
}
