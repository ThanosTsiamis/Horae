package io.github.thanostsiamis.horae.spring;

import io.github.thanostsiamis.horae.api.SchedulerState;
import io.github.thanostsiamis.horae.core.DefaultHorae;
import org.junit.jupiter.api.Test;
import org.springframework.boot.actuate.health.Status;

import static org.assertj.core.api.Assertions.assertThat;

class HoraeHealthIndicatorTest {

    @Test
    void reportsStateAndScheduleCount() {
        DefaultHorae horae = DefaultHorae.builder().build();
        horae.start();
        try {
            var health = new HoraeHealthIndicator(horae).health();
            assertThat(health.getStatus()).isEqualTo(Status.UP);
            assertThat(health.getDetails()).containsEntry("state", SchedulerState.STARTED.name())
                    .containsEntry("schedules", 0L);
        } finally {
            horae.close();
        }
    }

    @Test
    void closedSchedulerIsDown() {
        DefaultHorae horae = DefaultHorae.builder().build();
        horae.close();
        assertThat(new HoraeHealthIndicator(horae).health().getStatus()).isEqualTo(Status.DOWN);
    }
}
