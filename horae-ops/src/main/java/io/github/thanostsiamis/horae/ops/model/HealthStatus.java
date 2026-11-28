package io.github.thanostsiamis.horae.ops.model;

/** Read model for the dashboard health endpoint. */
public record HealthStatus(String state, long schedules, long deadLetters) {
}
