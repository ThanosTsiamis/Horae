package io.github.thanostsiamis.horae.api;

/**
 * What to do when a scheduled fire time was missed (node down, long pause, GC stall).
 */
public enum MisfirePolicy {
    /** Skip every missed occurrence and resume from the next future fire time. */
    SKIP,
    /** Fire the missed occurrence exactly once, as soon as possible. */
    FIRE_ONCE_NOW,
    /** Fire missed occurrences one after another, up to a bounded catch-up budget. */
    CATCH_UP
}
