package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.HoraeException;

import io.github.thanostsiamis.horae.api.control.AuditEvent;
import io.github.thanostsiamis.horae.api.control.AuditStore;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.Permission;

import java.time.Instant;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;

public final class InMemoryAuditStore implements AuditStore {

    private final List<AuditEvent> events = new CopyOnWriteArrayList<>();
    private static final int MAX_EVENTS = 100_000;

    @Override
    public void append(AuditEvent event) {
        if (events.size() >= MAX_EVENTS) {
            throw HoraeException.invalidArgument("in-memory audit store is full");
        }
        events.add(event);
    }

    @Override
    public List<AuditEvent> list(String tenant, Instant since, int limit) {
        return events.stream()
                .filter(event -> tenant == null || tenant.equals(event.tenant()))
                .filter(event -> since == null || !event.at().isBefore(since))
                .sorted(java.util.Comparator.comparing(AuditEvent::at).reversed())
                .limit(limit)
                .toList();
    }

    public static AuditEvent event(Actor actor, Permission permission, String action,
                                   String target, String tenant, boolean allowed) {
        return event(actor, permission, action, target, tenant, allowed, java.time.Clock.systemUTC());
    }

    public static AuditEvent event(Actor actor, Permission permission, String action,
                                   String target, String tenant, boolean allowed, java.time.Clock clock) {
        return new AuditEvent(UUID.randomUUID().toString(), actor, permission, action,
                target, tenant, clock.instant(), allowed);
    }
}
