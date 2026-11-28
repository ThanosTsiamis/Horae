package io.github.thanostsiamis.horae.workflow;

/**
 * Body of one workflow step. May throw; the engine turns the throwable into a
 * failed step and skips everything downstream of it.
 */
@FunctionalInterface
public interface StepFunction<T> {
    T apply(StepContext context) throws Exception;
}
