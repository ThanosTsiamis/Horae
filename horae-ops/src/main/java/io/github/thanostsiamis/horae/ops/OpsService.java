package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.Page;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.PageRequest;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.ReplayResult;
import io.github.thanostsiamis.horae.ops.model.HealthStatus;

import java.time.Instant;

/**
 * Application service for the ops dashboard. The dashboard (controller) talks only
 * to this interface; all store access lives in the implementation.
 */
public interface OpsService {

    Page<ScheduleSnapshot> schedules(PageRequest page);

    Page<DeadLetterEntry> deadLetters(PageRequest page);

    HealthStatus health();

    ReplayResult replay(String deadId, Instant notBefore);

    /** Authoritative variants: authorization is performed by the ManagementApi. */
    default Page<ScheduleSnapshot> schedules(Actor actor, io.github.thanostsiamis.horae.api.PageRequest page) {
        return schedules(page);
    }

    default Page<DeadLetterEntry> deadLetters(Actor actor, io.github.thanostsiamis.horae.api.PageRequest page) {
        return deadLetters(page);
    }

    default ReplayResult replay(Actor actor, String deadId, Instant notBefore) {
        return replay(deadId, notBefore);
    }
}
