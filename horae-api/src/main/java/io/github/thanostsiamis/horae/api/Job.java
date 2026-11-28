package io.github.thanostsiamis.horae.api;

/**
 * A unit of work. A lambda, a method reference or a Spring bean method — no public
 * no-argument constructor and no reflection-based instantiation.
 */
@FunctionalInterface
public interface Job {
    void execute(JobExecutionContext context) throws Exception;
}
