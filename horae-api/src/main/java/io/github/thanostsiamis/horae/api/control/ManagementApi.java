package io.github.thanostsiamis.horae.api.control;

import io.github.thanostsiamis.horae.api.ScheduleId;

import java.util.List;

/**
 * Authoritative control plane. Every call is checked against RBAC and written to
 * the audit store before it reaches the scheduler.
 */
public interface ManagementApi {

    List<StoredSchedule> listSchedules(Actor actor, String tenant);

    default io.github.thanostsiamis.horae.api.Page<StoredSchedule> listSchedules(
            Actor actor, String tenant, io.github.thanostsiamis.horae.api.PageRequest page) {
        java.util.List<StoredSchedule> all = listSchedules(actor, tenant);
        return io.github.thanostsiamis.horae.api.Page.of(
                all.stream().skip(page.offset()).limit(page.limit()).toList(),
                page.offset(), all.size());
    }

    ScheduleId create(Actor actor, StoredSchedule definition);

    void update(Actor actor, StoredSchedule definition);

    void pause(Actor actor, ScheduleId id);

    void resume(Actor actor, ScheduleId id);

    void cancel(Actor actor, ScheduleId id);

    default io.github.thanostsiamis.horae.api.Page<io.github.thanostsiamis.horae.api.failure.DeadLetterEntry>
            deadLetters(Actor actor, io.github.thanostsiamis.horae.api.PageRequest page) {
        throw new UnsupportedOperationException("dead-letter listing is not implemented");
    }

    void replay(Actor actor, String deadId);

    default void replay(Actor actor, String deadId, java.time.Instant notBefore) {
        replay(actor, deadId);
    }

    List<AuditEvent> audit(Actor actor, String tenant, int limit);
}
