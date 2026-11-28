package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.ops.JobLogStore.LogLine;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JobLogStoreTest {

    private static JobExecutionContext context(UUID executionId) {
        return new JobExecutionContext(JobId.of("logged-job"), ScheduleId.of("logged-schedule"),
                executionId, "idem-" + executionId, Instant.parse("2026-01-01T00:00:00Z"),
                Instant.parse("2026-01-01T00:00:01Z"), JobData.EMPTY, 1, 3, 0, 1, io.github.thanostsiamis.horae.api.TraceContext.NONE);
    }

    @Test
    void linesArePersistedPerExecutionInOrder() {
        JobLogStore store = new JobLogStore();
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        store.append(context(first), "first");
        store.append(context(second), "other");
        store.append(context(first), "second");

        assertThat(store.query(first)).extracting(LogLine::line)
                .containsExactly("first", "second");
        assertThat(store.query(first)).extracting(LogLine::lineNumber).containsExactly(1, 2);
        assertThat(store.query(first)).extracting(LogLine::jobId)
                .containsOnly("logged-job");
        assertThat(store.query(first).get(0).scheduleId()).isEqualTo("logged-schedule");
        assertThat(store.query(first).get(0).executionId()).isEqualTo(first);
        assertThat(store.query(second)).extracting(LogLine::line).containsExactly("other");
        assertThat(store.query(UUID.randomUUID())).isEmpty();
        assertThat(store.size()).isEqualTo(3);
    }

    @Test
    void boundedPerExecutionRetentionKeepsNewestLinesWithMonotonicNumbers() {
        JobLogStore store = new JobLogStore(2, 10);
        UUID id = UUID.randomUUID();
        store.append(context(id), "one");
        store.append(context(id), "two");
        store.append(context(id), "three");

        assertThat(store.query(id)).extracting(LogLine::line).containsExactly("two", "three");
        assertThat(store.query(id)).extracting(LogLine::lineNumber).containsExactly(2, 3);
        assertThat(store.query(id, 1)).extracting(LogLine::line).containsExactly("three");
        assertThat(store.size()).isEqualTo(2);
    }

    @Test
    void boundedExecutionRetentionEvictsLeastRecentlyAppendedExecution() {
        JobLogStore store = new JobLogStore(10, 1);
        UUID first = UUID.randomUUID();
        UUID second = UUID.randomUUID();
        store.append(context(first), "old");
        store.append(context(second), "new");

        assertThat(store.executionCount()).isEqualTo(1);
        assertThat(store.executionIds()).containsExactly(second);
        assertThat(store.query(first)).isEmpty();
        assertThat(store.query(second)).extracting(LogLine::line).containsExactly("new");
    }

    @Test
    void closeRejectsFurtherAppends() {
        JobLogStore store = new JobLogStore();
        store.append(context(UUID.randomUUID()), "before");
        store.close();
        assertThatThrownBy(() -> store.append(context(UUID.randomUUID()), "after"))
                .isInstanceOf(IllegalStateException.class);
        assertThat(store.allLines()).hasSize(1);
    }
}
