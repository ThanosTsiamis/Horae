package io.github.thanostsiamis.horae.api;

import java.util.List;

/**
 * Central facade. A Horae instance is an embedded scheduler node; several nodes
 * share a {@code JobStore} and coordinate through leases. No singleton, no global state.
 */
public interface Horae extends AutoCloseable {

    ScheduleId schedule(JobDefinition job, Schedule schedule, MisfirePolicy misfirePolicy);

    default ScheduleId schedule(JobDefinition job, Schedule schedule) {
        return schedule(job, schedule, MisfirePolicy.FIRE_ONCE_NOW);
    }

    Handle handle(ScheduleId id);

    void start();

    void pause();

    void resume();

    SchedulerState state();

    /** Number of schedules; always a bounded SQL COUNT in the JDBC store. */
    long count();

    /** The only listing API: bounded by PageRequest (limit capped at 1000). */
    Page<ScheduleSnapshot> list(PageRequest page);

    /** Replay a dead-lettered execution; returns false if the id is unknown. */
    io.github.thanostsiamis.horae.api.failure.ReplayResult replay(String deadId, java.time.Instant notBefore);

    /** Tenant-scoped view. Callers still own authorization; this only narrows the result. */
    default Page<ScheduleSnapshot> list(String tenant, PageRequest page) {
        Page<ScheduleSnapshot> found = list(page);
        List<ScheduleSnapshot> visible = found.items().stream()
                .filter(schedule -> java.util.Objects.equals(tenant, schedule.tenant()))
                .toList();
        return Page.of(visible, page.offset(), visible.size());
    }

    /** Tenant-scoped handle: refuses ids belonging to another tenant. */
    default Handle handle(ScheduleId id, String tenant) {
        Handle handle = handle(id);
        if (!java.util.Objects.equals(tenant, handle.info().tenant())) {
            throw HoraeException.notFound("unknown schedule for tenant: " + id);
        }
        return handle;
    }

    @Override
    void close();
}
