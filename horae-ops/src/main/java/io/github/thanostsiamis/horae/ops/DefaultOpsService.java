package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.Page;
import io.github.thanostsiamis.horae.api.PageRequest;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.ManagementApi;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.FailureStore;
import io.github.thanostsiamis.horae.api.failure.ReplayResult;
import io.github.thanostsiamis.horae.ops.model.HealthStatus;

import java.time.Clock;
import java.util.List;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import java.time.Instant;
import java.util.Objects;

/** Service implementation: the only class in horae-ops that touches stores. */
public final class DefaultOpsService implements OpsService {

    private final Horae horae;
    private final FailureStore failureStore;
    private final ManagementApi managementApi;
    private final Actor actor;
    private final Clock clock;

    public DefaultOpsService(Horae horae, FailureStore failureStore, ManagementApi managementApi,
                             Actor actor, Clock clock) {
        this.horae = Objects.requireNonNull(horae, "horae");
        this.failureStore = Objects.requireNonNull(failureStore, "failureStore");
        this.managementApi = managementApi;
        this.actor = actor;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public Page<ScheduleSnapshot> schedules(PageRequest page) {
        return horae.list(page);
    }

    @Override
    public Page<DeadLetterEntry> deadLetters(PageRequest page) {
        return Page.of(failureStore.listDead(page.limit(), page.offset()),
                page.offset(), failureStore.deadCount());
    }

    @Override
    public HealthStatus health() {
        return new HealthStatus(horae.state().name(), horae.count(), failureStore.deadCount());
    }

    @Override
    public Page<ScheduleSnapshot> schedules(Actor actor, io.github.thanostsiamis.horae.api.PageRequest page) {
        if (managementApi != null) {
            if (actor == null) {
                throw new IllegalStateException("an Actor is required when ManagementApi is configured");
            }
            String tenant = actor.tenants().stream().findFirst().orElse(null);
            managementApi.listSchedules(actor, tenant, page); // authorization + audit
            List<ScheduleSnapshot> visible = horae.list(page).items().stream()
                    .filter(snapshot -> actor.tenants().contains("*")
                            || actor.tenants().contains(snapshot.tenant()))
                    .toList();
            return Page.of(visible, page.offset(), visible.size());
        }
        return schedules(page);
    }

    @Override
    public Page<DeadLetterEntry> deadLetters(Actor actor, io.github.thanostsiamis.horae.api.PageRequest page) {
        if (managementApi != null) {
            if (actor == null) {
                throw new IllegalStateException("an Actor is required when ManagementApi is configured");
            }
            return managementApi.deadLetters(actor, page);
        }
        return deadLetters(page);
    }

    @Override
    public ReplayResult replay(Actor actor, String deadId, Instant notBefore) {
        if (managementApi != null) {
            if (actor == null) {
                throw new IllegalStateException("an Actor is required when ManagementApi is configured");
            }
            managementApi.replay(actor, deadId, notBefore);
            return ReplayResult.accepted(deadId, notBefore == null ? clock.instant() : notBefore);
        }
        return replay(deadId, notBefore);
    }

    @Override
    public ReplayResult replay(String deadId, Instant notBefore) {
        if (managementApi != null) {
            if (actor == null) {
                throw new IllegalStateException("an Actor is required when ManagementApi is configured");
            }
            managementApi.replay(actor, deadId, notBefore); // RBAC-checked and audited
            return ReplayResult.accepted(deadId, notBefore == null ? clock.instant() : notBefore);
        }
        return horae.replay(deadId, notBefore == null ? clock.instant() : notBefore);
    }
}
