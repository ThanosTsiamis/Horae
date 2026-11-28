package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.JobExecutionContext;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class WorkflowEngineTest {

    @Test
    void boundedExecutorDoesNotDeadlockWhenDependentIsDeclaredFirst() {
        ExecutorService bounded = Executors.newFixedThreadPool(1);
        try {
            WorkflowDefinition definition = WorkflowDefinition.named("bounded-dag")
                    .step("b", Set.of("a"), ctx -> "b")
                    .step("a", ctx -> "a")
                    .build();
            WorkflowResult result = new WorkflowEngine(bounded, null).execute(definition, "bounded-1");
            assertThat(result.succeeded()).isTrue();
        } finally {
            bounded.shutdownNow();
        }
    }

    @Test
    void completionExceptionFromStepBodyIsAFailure() {
        WorkflowDefinition definition = WorkflowDefinition.named("completion-failure")
                .step("boom", ctx -> {
                    throw new java.util.concurrent.CompletionException(
                            new IllegalStateException("boom"));
                })
                .build();

        WorkflowResult result = new WorkflowEngine().execute(definition, "exec-completion");

        assertThat(result.succeeded()).isFalse();
    }

    @Test
    void executesDagInDependencyOrder() {
        List<String> order = Collections.synchronizedList(new ArrayList<>());
        WorkflowDefinition definition = WorkflowDefinition.named("ordering")
                .step("a", ctx -> {
                    order.add("a");
                    return 1;
                })
                .step("b", ctx -> {
                    order.add("b");
                    return 2;
                })
                .step("c", ctx -> {
                    order.add("c");
                    return 3;
                })
                .step("ab", Set.of("a", "b"), ctx -> {
                    order.add("ab");
                    return 4;
                })
                .step("final", Set.of("c", "ab"), ctx -> {
                    order.add("final");
                    return 5;
                })
                .build();

        WorkflowResult result = new WorkflowEngine().execute(definition, "exec-order");

        assertThat(result.succeeded()).isTrue();
        assertThat(result.results()).containsKeys("a", "b", "c", "ab", "final");
        assertThat(order.indexOf("a")).isLessThan(order.indexOf("ab"));
        assertThat(order.indexOf("b")).isLessThan(order.indexOf("ab"));
        assertThat(order.indexOf("ab")).isLessThan(order.indexOf("final"));
        assertThat(order.indexOf("c")).isLessThan(order.indexOf("final"));
    }

    @Test
    void runsIndependentStepsInParallel() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(2);
        WorkflowDefinition definition = WorkflowDefinition.named("parallel")
                .step("left", ctx -> {
                    barrier.await(2, TimeUnit.SECONDS);
                    return "left";
                })
                .step("right", ctx -> {
                    barrier.await(2, TimeUnit.SECONDS);
                    return "right";
                })
                .build();

        long started = System.nanoTime();
        WorkflowResult result = new WorkflowEngine().execute(definition, "exec-parallel");
        long elapsedMillis = Duration.ofNanos(System.nanoTime() - started).toMillis();

        assertThat(result.succeeded()).isTrue();
        assertThat(result.results()).containsEntry("left", "left").containsEntry("right", "right");
        assertThat(elapsedMillis).isLessThan(1_500L);
    }

    @Test
    void passesDependencyResultsOnlyToDirectDependents() {
        WorkflowDefinition definition = WorkflowDefinition.named("results")
                .step("seed", ctx -> "value")
                .step("child", Set.of("seed"), ctx -> {
                    assertThat(ctx.results()).containsOnlyKeys("seed");
                    assertThat(ctx.result("seed", String.class)).isEqualTo("value");
                    assertThat(ctx.optionalResult("seed", String.class)).contains("value");
                    assertThat(ctx.executionId()).isEqualTo("exec-results");
                    return ctx.result("seed", String.class) + "!";
                })
                .step("grandchild", Set.of("child"), ctx ->
                        ctx.result("child", String.class) + "?")
                .build();

        WorkflowResult result = new WorkflowEngine().execute(definition, "exec-results");

        assertThat(result.orThrow())
                .containsEntry("seed", "value")
                .containsEntry("child", "value!")
                .containsEntry("grandchild", "value!?");
    }

    @Test
    void propagatesFailureAndSkipsDownstreamButKeepsIndependentBranch() {
        AtomicInteger independentRuns = new AtomicInteger();
        AtomicInteger skippedRuns = new AtomicInteger();
        WorkflowDefinition definition = WorkflowDefinition.named("failure")
                .step("independent", ctx -> {
                    independentRuns.incrementAndGet();
                    return "ok";
                })
                .step("boom", ctx -> {
                    throw new IllegalStateException("kaboom");
                })
                .step("downstream", Set.of("boom"), ctx -> {
                    skippedRuns.incrementAndGet();
                    return "unreachable";
                })
                .step("deep", Set.of("downstream"), ctx -> {
                    skippedRuns.incrementAndGet();
                    return "unreachable";
                })
                .build();

        WorkflowResult result = new WorkflowEngine().execute(definition, "exec-failure");

        assertThat(result.succeeded()).isFalse();
        assertThat(result).isInstanceOf(WorkflowResult.Failed.class);
        WorkflowResult.Failed failed = (WorkflowResult.Failed) result;
        assertThat(failed.stepId()).isEqualTo("boom");
        assertThat(failed.cause()).hasMessage("kaboom");
        assertThat(failed.skippedSteps()).contains("downstream", "deep").doesNotContain("boom");
        assertThat(independentRuns.get()).isEqualTo(1);
        assertThat(skippedRuns.get()).isZero();
        assertThat(failed.results()).containsEntry("independent", "ok").doesNotContainKey("downstream");
    }

    @Test
    void orThrowReportsFailedStep() {
        WorkflowDefinition definition = WorkflowDefinition.named("throw")
                .step("bad", ctx -> {
                    throw new IllegalArgumentException("bad step");
                })
                .build();

        assertThatThrownBy(() -> new WorkflowEngine()
                .execute(definition, TestContexts.context("exec-throw")).orThrow())
                .isInstanceOf(WorkflowExecutionException.class)
                .satisfies(thrown -> {
                    WorkflowExecutionException exception = (WorkflowExecutionException) thrown;
                    assertThat(exception.stepId()).isEqualTo("bad");
                    assertThat(exception).hasMessageContaining("bad step");
                });
    }

    @Test
    void rejectsCycles() {
        assertThatThrownBy(() -> WorkflowDefinition.named("cycle")
                .step("a", Set.of("b"), ctx -> 1)
                .step("b", Set.of("a"), ctx -> 2)
                .build())
                .hasMessageContaining("cycle");
    }

    @Test
    void rejectsDuplicateAndUnknownDependencies() {
        assertThatThrownBy(() -> WorkflowDefinition.named("duplicate")
                .step("a", ctx -> 1)
                .step("a", ctx -> 2)
                .build())
                .hasMessageContaining("duplicate");

        assertThatThrownBy(() -> WorkflowDefinition.named("unknown")
                .step("a", Set.of("missing"), ctx -> 1)
                .build())
                .hasMessageContaining("missing");
    }

    @Test
    void stepCanCheckpointThroughEngineStore() {
        InMemoryCheckpointStore store = InMemoryCheckpointStore.create();
        WorkflowEngine engine = new WorkflowEngine(store);
        AtomicInteger supplierCalls = new AtomicInteger();
        WorkflowDefinition definition = WorkflowDefinition.named("checkpointed")
                .step("cached", ctx -> ctx.checkpoint("expensive", () -> {
                    supplierCalls.incrementAndGet();
                    return "computed";
                }, String.class))
                .build();
        JobExecutionContext context = TestContexts.context("exec-checkpointed");

        assertThat(engine.execute(definition, context).orThrow()).containsEntry("cached", "computed");
        assertThat(engine.execute(definition, context).orThrow()).containsEntry("cached", "computed");
        assertThat(supplierCalls.get()).isEqualTo(1);
    }
}
