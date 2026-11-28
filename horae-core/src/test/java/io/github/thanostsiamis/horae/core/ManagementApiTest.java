package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.JobSpec;
import io.github.thanostsiamis.horae.api.control.Permission;
import io.github.thanostsiamis.horae.api.control.RbacPolicy;
import io.github.thanostsiamis.horae.api.control.ScheduleSpec;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class ManagementApiTest {

    private static StoredSchedule definition(String tenant) {
        JobSpec job = new JobSpec(JobId.tenant("group", "job", tenant), "handler", null, null, null,
                1, io.github.thanostsiamis.horae.api.OverlapPolicy.FORBID, 1, 5, null);
        return new StoredSchedule(job, ScheduleSpec.fixedRate(ScheduleId.of(tenant + "-schedule"),
                Duration.ZERO, Duration.ofSeconds(1), MisfirePolicy.SKIP), true);
    }

    @Test
    void viewerCannotCreateButAdminCanAndAuditRecordsBoth() {
        InMemoryDefinitionStore definitions = new InMemoryDefinitionStore();
        InMemoryJobHandlerRegistry handlers = new InMemoryJobHandlerRegistry();
        handlers.register("handler", context -> {});
        InMemoryAuditStore audit = new InMemoryAuditStore();
        Horae horae = DefaultHorae.builder().build();
        try {
            DeclarativeScheduler scheduler = new DeclarativeScheduler(horae, definitions, handlers);
            DefaultManagementApi api = new DefaultManagementApi(horae, definitions, scheduler,
                    new InMemoryFailureStore(), audit, RbacPolicy.defaultPolicy());

            Actor viewer = Actor.scoped("v1", Set.of("viewer"), "acme");
            assertThatThrownBy(() -> api.create(viewer, definition("acme")))
                    .isInstanceOf(HoraeException.class).hasMessageContaining("FORBIDDEN");

            Actor admin = Actor.system();
            ScheduleId id = api.create(admin, definition("acme"));
            assertThat(id.value()).isEqualTo("acme-schedule");
            assertThat(api.listSchedules(viewer, "acme")).hasSize(1);

            var events = audit.list(null, null, 100);
            assertThat(events).hasSize(3);
            assertThat(events).anyMatch(event -> event.permission() == Permission.SCHEDULE_WRITE
                    && !event.allowed() && event.actor().id().equals("v1"));
            assertThat(events).anyMatch(event -> event.allowed() && event.actor().id().equals("system"));
        } finally {
            horae.close();
        }
    }

    @Test
    void viewerCannotReadAudit() {
        InMemoryDefinitionStore definitions = new InMemoryDefinitionStore();
        InMemoryJobHandlerRegistry handlers = new InMemoryJobHandlerRegistry();
        InMemoryAuditStore audit = new InMemoryAuditStore();
        Horae horae = DefaultHorae.builder().build();
        try {
            DeclarativeScheduler scheduler = new DeclarativeScheduler(horae, definitions, handlers);
            DefaultManagementApi api = new DefaultManagementApi(horae, definitions, scheduler,
                    new InMemoryFailureStore(), audit, RbacPolicy.defaultPolicy());
            assertThatThrownBy(() -> api.audit(Actor.scoped("v", Set.of("viewer"), "acme"), "acme", 10))
                    .isInstanceOf(HoraeException.class).hasMessageContaining("FORBIDDEN");
        } finally {
            horae.close();
        }
    }
}
