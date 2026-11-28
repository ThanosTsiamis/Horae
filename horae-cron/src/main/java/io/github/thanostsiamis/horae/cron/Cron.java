package io.github.thanostsiamis.horae.cron;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;

import java.time.Instant;
import java.time.ZoneId;
import java.time.ZonedDateTime;
import java.util.Objects;
import java.util.Optional;

/** Cron schedule with an explicit time zone. Never uses the JVM default zone. */
public final class Cron implements Schedule {

    private final ScheduleId id;
    private final CronExpression expression;
    private final ZoneId zone;

    private Cron(ScheduleId id, String expression, ZoneId zone) {
        this.id = id;
        this.expression = new CronExpression(expression);
        this.zone = zone;
    }

    public static Cron expression(String expression) {
        return named(ScheduleId.of("cron:" + expression), expression);
    }

    public static Cron named(String id, String expression) {
        return named(ScheduleId.of(id), expression);
    }

    public static Cron named(ScheduleId id, String expression) {
        return new Cron(id, expression, ZoneId.of("UTC"));
    }

    public Cron zone(ZoneId zone) {
        Objects.requireNonNull(zone, "zone");
        return new Cron(id, expression.expression(), zone);
    }

    public Cron zone(String zoneId) {
        return zone(ZoneId.of(zoneId));
    }

    public ScheduleId id() {
        return id;
    }

    public String expressionText() {
        return expression.expression();
    }

    public ZoneId zone() {
        return zone;
    }

    @Override
    public Instant firstFireAt(Instant registeredAt) {
        return nextAfter(registeredAt).orElseThrow(() ->
                HoraeException.scheduling("cron expression produced no fire time: " + expression.expression(), null));
    }

    @Override
    public Optional<Instant> nextAfter(Instant previousFireAt) {
        ZonedDateTime previous = ZonedDateTime.ofInstant(previousFireAt, zone);
        return Optional.of(expression.nextAfter(previous).toInstant());
    }

    @Override
    public String toString() {
        return "Cron[" + id + " " + expression.expression() + " " + zone + "]";
    }
}
