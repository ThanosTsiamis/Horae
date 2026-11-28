package io.github.thanostsiamis.horae.api.control;

/** A complete, persistent schedule declaration. */
public record StoredSchedule(JobSpec job, ScheduleSpec schedule, boolean enabled) {

    public StoredSchedule {
        if (job == null || schedule == null) {
            throw new IllegalArgumentException("job and schedule are required");
        }
    }
}
