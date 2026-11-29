/**
 * Durable attempt history, dead-letter records, failure classification and replay.
 * A failure becomes a sealed {@link io.github.thanostsiamis.horae.api.failure.FailureDisposition}
 * that the engine turns into a retry, a park, or a dead-letter entry.
 */
package io.github.thanostsiamis.horae.api.failure;
