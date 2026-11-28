package io.github.thanostsiamis.horae.api;

import java.util.Objects;

/** Typed identity of a registered schedule. One job may have several schedules. */
public record ScheduleId(String value) {

    public ScheduleId {
        Objects.requireNonNull(value, "scheduleId");
        if (value.isBlank()) {
            throw HoraeException.invalidArgument("schedule id must not be blank");
        }
        if (value.length() > 200) {
            throw HoraeException.invalidArgument("schedule id must be at most 200 characters");
        }
    }

    public static ScheduleId of(String value) {
        return new ScheduleId(value);
    }

    @Override
    public String toString() {
        return value;
    }
}
