package io.github.thanostsiamis.horae.api.control;

import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Serializable schedule definition. */
public record ScheduleSpec(
        ScheduleId id,
        String type,
        String expression,
        String zone,
        Duration initialDelay,
        Duration period,
        Instant fireAt,
        MisfirePolicy misfire) {

    public ScheduleSpec {
        Objects.requireNonNull(id, "id");
        type = type == null ? "cron" : type;
        zone = zone == null ? "UTC" : zone;
        misfire = misfire == null ? MisfirePolicy.FIRE_ONCE_NOW : misfire;
        if (!type.equals("cron") && !type.equals("fixedRate") && !type.equals("once")) {
            throw new IllegalArgumentException("unsupported schedule type: " + type);
        }
    }

    public static ScheduleSpec cron(ScheduleId id, String expression, String zone, MisfirePolicy misfire) {
        return new ScheduleSpec(id, "cron", expression, zone, null, null, null, misfire);
    }

    public static ScheduleSpec fixedRate(ScheduleId id, Duration initialDelay, Duration period,
                                         MisfirePolicy misfire) {
        return new ScheduleSpec(id, "fixedRate", null, "UTC", initialDelay, period, null, misfire);
    }

    public static ScheduleSpec once(ScheduleId id, Instant fireAt, MisfirePolicy misfire) {
        return new ScheduleSpec(id, "once", null, "UTC", null, null, fireAt, misfire);
    }

}
