package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.SchedulerState;
import org.springframework.boot.actuate.health.Health;
import org.springframework.boot.actuate.health.HealthIndicator;
import org.springframework.boot.actuate.health.Status;

/** Exposes the scheduler's own state and schedule count to Actuator. */
public final class HoraeHealthIndicator implements HealthIndicator {

    private final Horae horae;

    public HoraeHealthIndicator(Horae horae) {
        this.horae = horae;
    }

    @Override
    public Health health() {
        SchedulerState state = horae.state();
        Status status = state == SchedulerState.STARTED ? Status.UP : Status.DOWN;
        try {
            return Health.status(status)
                    .withDetail("state", state.name())
                    .withDetail("schedules", horae.count())
                    .build();
        } catch (RuntimeException e) {
            return Health.down(e).withDetail("state", state.name()).build();
        }
    }
}
