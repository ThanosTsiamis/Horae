package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.DefinitionStore;
import io.github.thanostsiamis.horae.api.control.JobSpec;
import io.github.thanostsiamis.horae.api.control.RbacPolicy;
import io.github.thanostsiamis.horae.api.control.ScheduleSpec;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;
import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.List;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ReviewRegressionsTest {

    private static final Instant T0 = Instant.parse("2026-01-01T10:00:00Z");

    @Test
    void quotaWindowUsesConfiguredDuration() {
        InMemoryQuotaStore store = new InMemoryQuotaStore();
        DistributedQuotaGate gate = new DistributedQuotaGate(store, 2, Duration.ofHours(1),
                Clock.fixed(T0.plus(Duration.ofMinutes(10)), ZoneOffset.UTC));
        assertThat(gate.tryAcquire("acme")).isTrue();
        assertThat(gate.tryAcquire("acme")).isTrue();
        assertThat(gate.tryAcquire("acme")).isFalse();
    }

    @Test
    void operatorCannotManageAnotherTenant() {
        InMemoryDefinitionStore definitions = new InMemoryDefinitionStore();
        InMemoryJobHandlerRegistry handlers = new InMemoryJobHandlerRegistry();
        handlers.register("h", context -> {});
        Horae horae = DefaultHorae.builder().build();
        try {
            DeclarativeScheduler scheduler = new DeclarativeScheduler(horae, definitions, handlers);
            DefaultManagementApi api = new DefaultManagementApi(horae, definitions, scheduler,
                    new InMemoryFailureStore(), new InMemoryAuditStore(), RbacPolicy.defaultPolicy());

            Actor acmeOperator = Actor.scoped("op", Set.of("operator"), "acme");
            assertThatThrownBy(() -> api.create(acmeOperator, definition("victim")))
                    .isInstanceOf(HoraeException.class).hasMessageContaining("FORBIDDEN");

            Actor victimOperator = Actor.scoped("v2", Set.of("operator"), "victim");
            assertThat(api.create(victimOperator, definition("victim")).value()).isEqualTo("victim-schedule");
        } finally {
            horae.close();
        }
    }

    @Test
    void auditedActionsProduceOneEventEach() {
        InMemoryDefinitionStore definitions = new InMemoryDefinitionStore();
        InMemoryJobHandlerRegistry handlers = new InMemoryJobHandlerRegistry();
        handlers.register("h", context -> {});
        InMemoryAuditStore audit = new InMemoryAuditStore();
        Horae horae = DefaultHorae.builder().build();
        try {
            DeclarativeScheduler scheduler = new DeclarativeScheduler(horae, definitions, handlers);
            DefaultManagementApi api = new DefaultManagementApi(horae, definitions, scheduler,
                    new InMemoryFailureStore(), audit, RbacPolicy.defaultPolicy());
            api.create(Actor.system(), definition("acme"));
            assertThat(audit.list(null, null, 10)).hasSize(1);
        } finally {
            horae.close();
        }
    }

    private static StoredSchedule definition(String tenant) {
        JobSpec job = new JobSpec(JobId.tenant("g", "j", tenant), "h", null, null, null, 1,
                io.github.thanostsiamis.horae.api.OverlapPolicy.FORBID, 1, 5, List.of());
        return new StoredSchedule(job, ScheduleSpec.once(ScheduleId.of(tenant + "-schedule"),
                T0.plusSeconds(60), MisfirePolicy.SKIP), true);
    }
}
