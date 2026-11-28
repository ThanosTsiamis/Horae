package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.AuditEvent;
import io.github.thanostsiamis.horae.api.control.AuditStore;
import io.github.thanostsiamis.horae.api.control.DefinitionStore;
import io.github.thanostsiamis.horae.api.control.ManagementApi;
import io.github.thanostsiamis.horae.api.control.Permission;
import io.github.thanostsiamis.horae.api.control.RbacPolicy;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.FailureStore;

import java.time.Clock;
import java.time.Instant;
import java.util.List;
import java.util.UUID;

/** Enforcing control plane: authorize, audit, then act. */
public final class DefaultManagementApi implements ManagementApi {

    private final Horae horae;
    private final DefinitionStore definitions;
    private final DeclarativeScheduler scheduler;
    private final FailureStore failures;
    private final AuditStore audit;
    private final RbacPolicy rbac;
    private final Clock clock;

    public DefaultManagementApi(Horae horae, DefinitionStore definitions,
                                DeclarativeScheduler scheduler, FailureStore failures,
                                AuditStore audit, RbacPolicy rbac) {
        this(horae, definitions, scheduler, failures, audit, rbac, Clock.systemUTC());
    }

    public DefaultManagementApi(Horae horae, DefinitionStore definitions,
                                DeclarativeScheduler scheduler, FailureStore failures,
                                AuditStore audit, RbacPolicy rbac, Clock clock) {
        this.horae = horae;
        this.definitions = definitions;
        this.scheduler = scheduler;
        this.failures = failures;
        this.audit = audit;
        this.rbac = rbac;
        this.clock = clock;
    }

    @Override
    public List<StoredSchedule> listSchedules(Actor actor, String tenant) {
        check(actor, Permission.SCHEDULE_READ, tenant, "list", "");
        return tenant == null ? definitions.list() : definitions.list(tenant);
    }

    @Override
    public io.github.thanostsiamis.horae.api.Page<StoredSchedule> listSchedules(
            Actor actor, String tenant, io.github.thanostsiamis.horae.api.PageRequest page) {
        check(actor, Permission.SCHEDULE_READ, tenant, "list", "");
        return io.github.thanostsiamis.horae.api.Page.of(
                definitions.list(tenant, page.limit(), page.offset()),
                page.offset(), definitions.count(tenant));
    }

    @Override
    public ScheduleId create(Actor actor, StoredSchedule definition) {
        String tenant = definition.job().id().tenant();
        check(actor, Permission.SCHEDULE_WRITE, tenant, "create", definition.schedule().id().value());
        return scheduler.publish(definition);
    }

    @Override
    public void update(Actor actor, StoredSchedule definition) {
        String tenant = definition.job().id().tenant();
        StoredSchedule stored = definitions.find(definition.schedule().id())
                .orElseThrow(() -> HoraeException.notFound("unknown schedule: " + definition.schedule().id()));
        if (!java.util.Objects.equals(stored.job().id().tenant(), tenant)) {
            check(actor, Permission.SCHEDULE_WRITE, stored.job().id().tenant(), "update", definition.schedule().id().value());
            throw new HoraeException("FORBIDDEN", "FORBIDDEN: cannot change schedule tenant");
        }
        check(actor, Permission.SCHEDULE_WRITE, tenant, "update", definition.schedule().id().value());
        scheduler.unpublish(definition.schedule().id());
        scheduler.publish(definition);
    }

    @Override
    public void pause(Actor actor, ScheduleId id) {
        StoredSchedule definition = definitions.find(id).orElseThrow(() -> HoraeException.notFound("unknown schedule: " + id));
        check(actor, Permission.SCHEDULE_WRITE, definition.job().id().tenant(), "pause", id.value());
        scheduler.pause(id);
    }

    @Override
    public void resume(Actor actor, ScheduleId id) {
        StoredSchedule definition = definitions.find(id).orElseThrow(() -> HoraeException.notFound("unknown schedule: " + id));
        check(actor, Permission.SCHEDULE_WRITE, definition.job().id().tenant(), "resume", id.value());
        scheduler.resume(id);
    }

    @Override
    public void cancel(Actor actor, ScheduleId id) {
        StoredSchedule definition = definitions.find(id).orElseThrow(() -> HoraeException.notFound("unknown schedule: " + id));
        check(actor, Permission.SCHEDULE_DELETE, definition.job().id().tenant(), "cancel", id.value());
        scheduler.unpublish(id);
    }

    @Override
    public io.github.thanostsiamis.horae.api.Page<io.github.thanostsiamis.horae.api.failure.DeadLetterEntry>
            deadLetters(Actor actor, io.github.thanostsiamis.horae.api.PageRequest page) {
        String tenant = actor.tenants().stream().findFirst().orElse(null);
        check(actor, Permission.REPLAY, tenant, "dead-letters", "");
        List<DeadLetterEntry> visible = failures.listDead(page.limit(), page.offset()).stream()
                .filter(entry -> actor.tenants().contains("*")
                        || actor.tenants().contains(entry.jobId().tenant()))
                .toList();
        return io.github.thanostsiamis.horae.api.Page.of(visible, page.offset(), visible.size());
    }

    @Override
    public void replay(Actor actor, String deadId) {
        replay(actor, deadId, clock.instant());
    }

    @Override
    public void replay(Actor actor, String deadId, Instant notBefore) {
        DeadLetterEntry entry = failures.findDead(deadId).orElseThrow(() -> HoraeException.notFound("unknown dead letter"));
        String tenant = entry.jobId().tenant();
        check(actor, Permission.REPLAY, tenant, "replay", deadId);
        horae.replay(deadId, notBefore == null ? clock.instant() : notBefore);
    }

    @Override
    public List<AuditEvent> audit(Actor actor, String tenant, int limit) {
        check(actor, Permission.AUDIT_READ, tenant, "audit", "");
        return audit.list(tenant, null, limit);
    }

    private void check(Actor actor, Permission permission, String tenant, String action, String target) {
        boolean allowed = rbac.allowed(actor, permission, tenant);
        record(actor, permission, action, target, tenant, allowed);
        if (!allowed) {
            throw new HoraeException("FORBIDDEN", "FORBIDDEN: actor " + actor.id()
                    + " cannot " + permission + " in tenant " + tenant);
        }
    }

    private void record(Actor actor, Permission permission, String action,
                        String target, String tenant, boolean allowed) {
        audit.append(new AuditEvent(UUID.randomUUID().toString(), actor, permission, action,
                target, tenant, clock.instant(), allowed));
    }
}
