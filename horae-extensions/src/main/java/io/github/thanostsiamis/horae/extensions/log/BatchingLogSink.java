package io.github.thanostsiamis.horae.extensions.log;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import io.github.thanostsiamis.horae.api.spi.EventPublisher;
import io.github.thanostsiamis.horae.api.spi.LogSink;

import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Deque;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;

/**
 * Buffers log lines per execution and publishes them as JSON arrays to an
 * {@link EventPublisher} topic. Batches flush when full, on an optional periodic timer,
 * on an explicit {@link #flush()} and on {@link #close()}.
 *
 * <p>Failed publishes are retained and retried by later flushes; if the buffer exceeds
 * {@code maxBufferedLines}, the oldest pending batches are dropped and counted rather
 * than risking unbounded memory growth.
 */
public final class BatchingLogSink implements LogSink {

    private final EventPublisher publisher;
    private final String topic;
    private final int batchSize;
    private final int maxBufferedLines;
    private final Clock clock;
    private final ObjectMapper mapper = new ObjectMapper();
    private final Object lock = new Object();
    private final Deque<List<Line>> pending = new ArrayDeque<>();
    private final ScheduledExecutorService scheduler;

    private List<Line> current = new ArrayList<>();
    private int bufferedLines;
    private volatile long failedFlushes;
    private volatile long droppedLines;
    private boolean closed;

    private BatchingLogSink(EventPublisher publisher, String topic, int batchSize, int maxBufferedLines,
                            Clock clock, Duration flushInterval) {
        this.publisher = publisher;
        this.topic = topic;
        this.batchSize = batchSize;
        this.maxBufferedLines = maxBufferedLines;
        this.clock = clock;
        if (flushInterval == null) {
            this.scheduler = null;
        } else {
            ThreadFactory factory = runnable -> {
                Thread thread = new Thread(runnable, "horae-log-flush");
                thread.setDaemon(true);
                return thread;
            };
            this.scheduler = Executors.newSingleThreadScheduledExecutor(factory);
            this.scheduler.scheduleAtFixedRate(this::safeFlush,
                    flushInterval.toMillis(), flushInterval.toMillis(), TimeUnit.MILLISECONDS);
        }
    }

    public static Builder builder(EventPublisher publisher, String topic) {
        return new Builder(publisher, topic);
    }

    @Override
    public void append(JobExecutionContext context, String line) {
        Objects.requireNonNull(context, "context");
        Objects.requireNonNull(line, "line");
        Line record = new Line(context, line, clock.instant());
        synchronized (lock) {
            if (closed) {
                throw new HoraeException("LOG_SINK_CLOSED", "Log sink is closed");
            }
            current.add(record);
            bufferedLines++;
            while (bufferedLines > maxBufferedLines && !pending.isEmpty()) {
                List<Line> dropped = pending.removeFirst();
                bufferedLines -= dropped.size();
                droppedLines += dropped.size();
            }
            if (current.size() >= batchSize) {
                List<Line> batch = List.copyOf(current);
                current = new ArrayList<>();
                publishBatch(batch);
            }
        }
    }

    /** Publish whatever is buffered right now. */
    public void flush() {
        synchronized (lock) {
            flushLocked();
        }
    }

    private void safeFlush() {
        try {
            flush();
        } catch (RuntimeException ignored) {
            // A flush failure is recorded in publishBatch and retried on the next tick.
        }
    }

    private void flushLocked() {
        boolean currentPublished = true;
        if (!current.isEmpty()) {
            List<Line> batch = List.copyOf(current);
            current = new ArrayList<>();
            currentPublished = publishBatch(batch);
        }
        // Retry at most one previously failed batch per flush, keeping the order stable.
        if (currentPublished && !pending.isEmpty()) {
            List<Line> oldest = pending.removeFirst();
            publishBatch(oldest); // re-queued at the front if publishing fails
        }
    }

    /** Returns true when the batch was published, false when it was retained for retry. */
    private boolean publishBatch(List<Line> batch) {
        if (batch.isEmpty()) {
            return true;
        }
        try {
            List<Map<String, Object>> records = new ArrayList<>(batch.size());
            for (Line line : batch) {
                records.add(toMap(line));
            }
            Map<String, String> headers = new LinkedHashMap<>();
            headers.put("content-type", "application/json");
            headers.put("x-horae-count", Integer.toString(batch.size()));
            headers.put("x-horae-job-id", batch.getFirst().context().jobId().toString());
            headers.put("x-horae-execution-id", batch.getFirst().context().executionId().toString());
            publisher.publish(topic, headers, mapper.writeValueAsString(records));
            bufferedLines -= batch.size();
            return true;
        } catch (JsonProcessingException | RuntimeException e) {
            failedFlushes++;
            pending.addFirst(List.copyOf(batch));
            return false;
        }
    }

    private static Map<String, Object> toMap(Line line) {
        JobExecutionContext context = line.context();
        Map<String, Object> record = new LinkedHashMap<>();
        record.put("timestamp", line.at().toString());
        record.put("line", line.text());
        record.put("jobId", context.jobId().toString());
        record.put("jobGroup", context.jobId().group());
        record.put("jobName", context.jobId().name());
        record.put("tenant", context.jobId().tenant());
        record.put("scheduleId", context.scheduleId().toString());
        record.put("executionId", context.executionId().toString());
        record.put("idempotencyKey", context.idempotencyKey());
        record.put("scheduledAt", context.scheduledAt().toString());
        record.put("startedAt", context.startedAt().toString());
        record.put("attempt", context.attempt());
        record.put("maxAttempts", context.maxAttempts());
        record.put("shardIndex", context.shardIndex());
        record.put("shardTotal", context.shardTotal());
        return record;
    }

    public long failedFlushes() {
        return failedFlushes;
    }

    public long droppedLines() {
        return droppedLines;
    }

    public int bufferedLines() {
        synchronized (lock) {
            return bufferedLines;
        }
    }

    @Override
    public void close() {
        synchronized (lock) {
            if (closed) {
                return;
            }
            closed = true;
            flushLocked();
            if (scheduler != null) {
                scheduler.shutdownNow();
            }
            publisher.close();
        }
    }

    private record Line(JobExecutionContext context, String text, Instant at) {
    }

    /** Explicit publisher, topic and buffering policy; no global configuration. */
    public static final class Builder {
        private final EventPublisher publisher;
        private final String topic;
        private int batchSize = 100;
        private int maxBufferedLines = 10_000;
        private Clock clock = Clock.systemUTC();
        private Duration flushInterval = Duration.ofSeconds(1);

        private Builder(EventPublisher publisher, String topic) {
            this.publisher = Objects.requireNonNull(publisher, "publisher");
            if (topic == null || topic.isBlank()) {
                throw HoraeException.invalidArgument("topic must not be blank");
            }
            this.topic = topic;
        }

        public Builder batchSize(int batchSize) {
            if (batchSize < 1) {
                throw HoraeException.invalidArgument("batchSize must be at least 1");
            }
            this.batchSize = batchSize;
            return this;
        }

        public Builder maxBufferedLines(int maxBufferedLines) {
            if (maxBufferedLines < 1) {
                throw HoraeException.invalidArgument("maxBufferedLines must be at least 1");
            }
            this.maxBufferedLines = Math.max(maxBufferedLines, batchSize);
            return this;
        }

        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        /** Set to null to disable the background timer and flush manually. */
        public Builder flushInterval(Duration flushInterval) {
            if (flushInterval != null && (flushInterval.isZero() || flushInterval.isNegative())) {
                throw HoraeException.invalidArgument("flushInterval must be positive");
            }
            this.flushInterval = flushInterval;
            return this;
        }

        public BatchingLogSink build() {
            return new BatchingLogSink(publisher, topic, batchSize, maxBufferedLines, clock, flushInterval);
        }
    }
}
