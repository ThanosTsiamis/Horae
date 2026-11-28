package io.github.thanostsiamis.horae.core;

/**
 * A gate consulted before a job attempt is handed to a worker. DefaultHorae
 * can consult an implementation later without knowing anything about rate
 * limiting; the gate decides whether this tenant may start another execution.
 */
@FunctionalInterface
public interface ExecutionGate {

    /**
     * @param tenant the job's tenant id (may be the empty default tenant)
     * @return {@code true} when execution may proceed, {@code false} when it
     *         should be deferred or dropped
     */
    boolean tryAcquire(String tenant);
}
