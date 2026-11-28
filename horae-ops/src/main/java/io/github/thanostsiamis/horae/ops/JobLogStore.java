package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.spi.LogSink;

import java.time.Clock;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.UUID;

/**
 * LogSink that keeps bounded job output per execution id.
 *
 * <p>Two independent bounds apply: at most {@code maxLinesPerExecution} lines are
 * retained for each execution (oldest first), and at most {@code maxExecutions}
 * execution ids are retained overall (least recently appended first). All
 * operations are synchronized so concurrent virtual-thread jobs can log safely.</p>
 */
public final class JobLogStore implements LogSink {

    public record LogLine(
            UUID executionId,
            String jobId,
            String scheduleId,
            int lineNumber,
            Instant timestamp,
            String line) {
    }

    private final int maxLinesPerExecution;
    private final int maxExecutions;
    private final Clock clock;
    private final Map<UUID, ArrayDeque<LogLine>> byExecution = new LinkedHashMap<>();
    private boolean closed;

    public JobLogStore() {
        this(1_000, 1_000, Clock.systemUTC());
    }

    public JobLogStore(int maxLinesPerExecution, int maxExecutions) {
        this(maxLinesPerExecution, maxExecutions, Clock.systemUTC());
    }

    public JobLogStore(int maxLinesPerExecution, int maxExecutions, Clock clock) {
        if (maxLinesPerExecution < 1 || maxExecutions < 1) {
            throw new IllegalArgumentException("retention bounds must be at least 1");
        }
        this.maxLinesPerExecution = maxLinesPerExecution;
        this.maxExecutions = maxExecutions;
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public synchronized void append(JobExecutionContext context, String line) {
        ensureOpen();
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(line, "line");
        UUID executionId = context.executionId();
        if (!byExecution.containsKey(executionId) && byExecution.size() >= maxExecutions) {
            UUID oldest = byExecution.keySet().iterator().next();
            byExecution.remove(oldest);
        }
        ArrayDeque<LogLine> lines = byExecution.computeIfAbsent(executionId, id -> new ArrayDeque<>());
        int nextNumber = lines.isEmpty() ? 1 : lines.getLast().lineNumber() + 1;
        lines.addLast(new LogLine(executionId,
                context.jobId().toString(),
                context.scheduleId().toString(),
                nextNumber,
                clock.instant(),
                line));
        while (lines.size() > maxLinesPerExecution) {
            lines.removeFirst();
        }
    }

    /** Returns a snapshot of all retained lines for one execution, oldest first. */
    public synchronized List<LogLine> query(UUID executionId) {
        ArrayDeque<LogLine> lines = byExecution.get(executionId);
        return lines == null ? List.of() : List.copyOf(lines);
    }

    /** Returns the last {@code limit} retained lines for one execution, oldest first. */
    public synchronized List<LogLine> query(UUID executionId, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least 1");
        }
        List<LogLine> all = query(executionId);
        if (all.size() <= limit) {
            return all;
        }
        return List.copyOf(all.subList(all.size() - limit, all.size()));
    }

    public synchronized List<UUID> executionIds() {
        return List.copyOf(byExecution.keySet());
    }

    public synchronized int executionCount() {
        return byExecution.size();
    }

    public synchronized int size() {
        return byExecution.values().stream().mapToInt(ArrayDeque::size).sum();
    }

    public synchronized void clear() {
        byExecution.clear();
    }

    @Override
    public synchronized void close() {
        closed = true;
    }

    private void ensureOpen() {
        if (closed) {
            throw new IllegalStateException("JobLogStore is closed");
        }
    }

    /** Convenience: all retained lines across every execution, in append order. */
    public synchronized List<LogLine> allLines() {
        List<LogLine> result = new ArrayList<>();
        byExecution.values().forEach(result::addAll);
        return List.copyOf(result);
    }
}
