package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.ScheduleId;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class DueIndexTest {

    @Test
    void returnsOnlyDueEntriesInTimeOrder() {
        DueIndex index = new DueIndex();
        Instant now = Instant.parse("2026-01-01T10:00:00Z");
        index.schedule(ScheduleId.of("later"), now.plusSeconds(60));
        index.schedule(ScheduleId.of("first"), now.minusSeconds(10));
        index.schedule(ScheduleId.of("second"), now.minusSeconds(5));

        List<String> ids = index.due(now, 10).stream().map(hit -> hit.getKey().value()).toList();
        assertThat(ids).containsExactly("first", "second");
    }

    @Test
    void reschedulingAndRemovalKeepTheIndexClean() {
        DueIndex index = new DueIndex();
        Instant now = Instant.parse("2026-01-01T10:00:00Z");
        index.schedule(ScheduleId.of("job"), now.minusSeconds(1));
        index.schedule(ScheduleId.of("job"), now.plusSeconds(60));
        assertThat(index.due(now, 10)).isEmpty();
        index.remove(ScheduleId.of("job"));
        assertThat(index.size()).isZero();
    }
}
