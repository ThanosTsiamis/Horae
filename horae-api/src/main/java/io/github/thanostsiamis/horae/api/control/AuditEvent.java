package io.github.thanostsiamis.horae.api.control;

import java.time.Instant;

/** Immutable record of a management action, allowed or denied. */
public record AuditEvent(String id, Actor actor, Permission permission, String action,
                         String target, String tenant, Instant at, boolean allowed) {
}
