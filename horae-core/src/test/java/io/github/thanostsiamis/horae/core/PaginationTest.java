package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.Page;
import io.github.thanostsiamis.horae.api.PageRequest;
import io.github.thanostsiamis.horae.api.ScheduleId;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class PaginationTest {

    @Test
    void pageRequestRejectsAbsurdLimits() {
        assertThatThrownBy(() -> new PageRequest(1_000_000, 0))
                .isInstanceOf(HoraeException.class).hasMessageContaining("limit");
        assertThatThrownBy(() -> new PageRequest(10, -1))
                .isInstanceOf(HoraeException.class).hasMessageContaining("offset");
    }

    @Test
    void horaeListIsPaginated() {
        DefaultHorae horae = DefaultHorae.builder().build();
        try {
            Instant fire = Instant.now().plusSeconds(60);
            for (int i = 0; i < 5; i++) {
                horae.schedule(JobDefinition.named("j").running(c -> {}).build(),
                        Once.at(ScheduleId.of("page-" + i), fire), MisfirePolicy.SKIP);
            }
            Page<io.github.thanostsiamis.horae.api.ScheduleSnapshot> page =
                    horae.list(new PageRequest(2, 2));
            assertThat(page.items()).hasSize(2);
            assertThat(page.offset()).isEqualTo(2);
            assertThat(page.total()).isEqualTo(5);
            assertThat(page.hasMore()).isTrue();
            assertThat(horae.list(new io.github.thanostsiamis.horae.api.PageRequest(2, 4)).items()).hasSize(1);
        } finally {
            horae.close();
        }
    }
}
