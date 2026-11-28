package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobExecutionContext;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Runs a validated DAG. Every step is submitted to a virtual thread; a step starts
 * as soon as all of its declared dependencies have succeeded. Step results are
 * published only to direct dependents, and a failure skips the transitive
 * downstream subgraph while unrelated branches continue.
 */
public final class WorkflowEngine implements AutoCloseable {

    private final Executor executor;
    private final boolean ownsExecutor;
    private final CheckpointStore checkpointStore;

    /** Virtual threads per execution, no durable checkpoints. */
    public WorkflowEngine() {
        this(Executors.newVirtualThreadPerTaskExecutor(), true, null);
    }

    public WorkflowEngine(CheckpointStore checkpointStore) {
        this(Executors.newVirtualThreadPerTaskExecutor(), true, checkpointStore);
    }

    /** Caller-owned executor: useful for tests and for embedding in a scheduler. */
    public WorkflowEngine(Executor executor, CheckpointStore checkpointStore) {
        this(executor, false, checkpointStore);
    }

    private WorkflowEngine(Executor executor, boolean ownsExecutor, CheckpointStore checkpointStore) {
        this.executor = Objects.requireNonNull(executor, "executor");
        this.ownsExecutor = ownsExecutor;
        this.checkpointStore = checkpointStore;
    }

    public WorkflowResult execute(WorkflowDefinition definition, JobExecutionContext jobContext) {
        Objects.requireNonNull(jobContext, "jobContext");
        return execute(definition, jobContext.executionId().toString(), jobContext);
    }

    public WorkflowResult execute(WorkflowDefinition definition, String executionId) {
        return execute(definition, executionId, null);
    }

    private WorkflowResult execute(WorkflowDefinition definition, String executionId,
                                   JobExecutionContext jobContext) {
        Objects.requireNonNull(definition, "definition");
        Objects.requireNonNull(executionId, "executionId");
        List<WorkflowStep<?>> steps = definition.steps();
        Map<String, CompletableFuture<Void>> completions = new LinkedHashMap<>();
        for (WorkflowStep<?> step : steps) {
            completions.put(step.id(), new CompletableFuture<>());
        }
        Map<String, Object> results = new ConcurrentHashMap<>();
        Set<String> skipped = ConcurrentHashMap.newKeySet();
        AtomicReference<StepFailure> firstFailure = new AtomicReference<>();
        Checkpointer checkpointer = checkpointStore == null ? null
                : new Checkpointer(checkpointStore, executionId);

        // Submit in topological waves so a bounded executor can never have a dependent
        // occupying the only thread while its dependency is still queued.
        java.util.Set<String> submitted = new java.util.HashSet<>();
        while (submitted.size() < steps.size()) {
        List<WorkflowStep<?>> ready = steps.stream()
                .filter(step -> !submitted.contains(step.id()))
                .filter(step -> step.dependsOn().stream().allMatch(submitted::contains))
                .toList();
        if (ready.isEmpty()) {
            throw new IllegalArgumentException("workflow contains a dependency cycle");
        }
        for (WorkflowStep<?> step : ready) {
            submitted.add(step.id());
            CompletableFuture<Void> mine = completions.get(step.id());
            List<CompletableFuture<Void>> dependencies = step.dependsOn().stream()
                    .map(completions::get)
                    .toList();
            executor.execute(() -> {
                try {
                    if (!dependencies.isEmpty()) {
                        try {
                            CompletableFuture.allOf(dependencies.toArray(CompletableFuture[]::new)).join();
                        } catch (CompletionException dependencyFailed) {
                            skipped.add(step.id());
                            mine.completeExceptionally(new WorkflowStepSkippedException(
                                    step.id(), dependencyFailed.getCause()));
                            return;
                        }
                    }
                    StepContext context = new StepContext(executionId, jobContext, step.id(),
                            dependencyResults(step, results), checkpointer);
                    Object value = step.body().apply(context);
                    if (value != null) {
                        results.put(step.id(), value);
                    }
                    mine.complete(null);
                } catch (Throwable failure) {
                    firstFailure.compareAndSet(null, new StepFailure(step.id(), failure));
                    mine.completeExceptionally(failure);
                }
            });
        }
        }

        // Wait for every branch, including ones that finish after an early failure.
        for (CompletableFuture<Void> completion : completions.values()) {
            completion.handle((ignored, failure) -> null).join();
        }

        StepFailure failure = firstFailure.get();
        if (failure != null) {
            return new WorkflowResult.Failed(
                    failure.stepId(), failure.cause(), skipped, results);
        }
        return new WorkflowResult.Completed(results);
    }

    private static Map<String, Object> dependencyResults(WorkflowStep<?> step,
                                                         Map<String, Object> results) {
        Map<String, Object> visible = new HashMap<>();
        for (String dependency : step.dependsOn()) {
            Object value = results.get(dependency);
            if (value != null) {
                visible.put(dependency, value);
            }
        }
        return visible;
    }

    /** Closes the virtual-thread executor when this engine created it. */
    @Override
    public void close() {
        if (ownsExecutor) {
            ((java.util.concurrent.ExecutorService) executor).shutdown();
        }
    }

    private record StepFailure(String stepId, Throwable cause) {
    }
}
