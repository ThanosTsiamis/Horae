package io.github.thanostsiamis.horae.api;

/**
 * What to do when a schedule becomes due while its previous execution is still running.
 */
public enum OverlapPolicy {
    /** Allow concurrent runs of the same schedule. */
    ALLOW,
    /** Skip the new occurrence and wait for the next one. */
    FORBID,
    /** Interrupt the running execution and start the new one. */
    REPLACE
}
