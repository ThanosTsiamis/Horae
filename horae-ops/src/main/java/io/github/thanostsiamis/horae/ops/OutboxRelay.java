package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.EventPublisher;
import io.github.thanostsiamis.horae.api.spi.OutboxRecord;
import io.github.thanostsiamis.horae.api.spi.OutboxStore;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Drains an outbox to an {@link EventPublisher}.
 *
 * <p>When the store implements {@link LeasedOutboxStore}, the relay claims batches
 * atomically, which makes several relay nodes safe: each record is owned by one
 * node at a time, and a crashed node's lease expires so its batch is reclaimed.
 * Delivery is at-least-once — a node that dies after publishing but before marking
 * the record will cause one duplicate — so the publisher should be idempotent.
 * With a plain {@code OutboxStore} the relay falls back to {@code pending()} and
 * is only safe for a single node.</p>
 *
 * <p>The relay never owns the store or publisher; the caller closes those.</p>
 */
public final class OutboxRelay implements AutoCloseable {

    private final OutboxStore store;
    private final EventPublisher publisher;
    private final String nodeId;
    private final int batchSize;
    private final Duration pollInterval;
    private final Duration leaseDuration;
    private final java.time.Clock clock;
    private final ExecutorService worker;
    private final AtomicLong published = new AtomicLong();
    private final AtomicLong failures = new AtomicLong();
    private volatile boolean running;
    private volatile Throwable lastFailure;

    public OutboxRelay(OutboxStore store, EventPublisher publisher) {
        this(store, publisher, java.time.Clock.systemUTC());
    }

    public OutboxRelay(OutboxStore store, EventPublisher publisher, java.time.Clock clock) {
        this(store, publisher, UUID.randomUUID().toString(), 100,
                Duration.ofMillis(100), Duration.ofSeconds(30), clock);
    }

    public OutboxRelay(OutboxStore store, EventPublisher publisher, String nodeId, int batchSize,
                       Duration pollInterval, Duration leaseDuration) {
        this(store, publisher, nodeId, batchSize, pollInterval, leaseDuration, java.time.Clock.systemUTC());
    }

    public OutboxRelay(OutboxStore store, EventPublisher publisher, String nodeId, int batchSize,
                       Duration pollInterval, Duration leaseDuration, java.time.Clock clock) {
        this.store = Objects.requireNonNull(store, "store");
        this.publisher = Objects.requireNonNull(publisher, "publisher");
        this.nodeId = Objects.requireNonNull(nodeId, "nodeId");
        if (batchSize < 1) {
            throw HoraeException.invalidArgument("batchSize must be at least 1");
        }
        if (pollInterval == null || pollInterval.isNegative() || pollInterval.isZero()) {
            throw HoraeException.invalidArgument("pollInterval must be positive");
        }
        if (leaseDuration == null || leaseDuration.isNegative() || leaseDuration.isZero()) {
            throw HoraeException.invalidArgument("leaseDuration must be positive");
        }
        this.batchSize = batchSize;
        this.pollInterval = pollInterval;
        this.leaseDuration = leaseDuration;
        this.clock = java.util.Objects.requireNonNull(clock, "clock");
        this.worker = Executors.newSingleThreadExecutor(Thread.ofVirtual().factory());
    }

    public void start() {
        if (running) {
            return;
        }
        running = true;
        worker.submit(this::loop);
    }

    /** Run one bounded drain cycle synchronously; returns the number published. */
    public int runOnce() {
        Instant now = clock.instant();
        List<OutboxRecord> batch;
        if (store instanceof LeasedOutboxStore leased) {
            batch = leased.claim(batchSize, nodeId, leaseDuration, now);
        } else {
            batch = store.pending(batchSize);
        }
        int sent = 0;
        for (OutboxRecord record : batch) {
            try {
                publisher.publish(record.topic(), record.headers(), record.payload());
                if (store instanceof LeasedOutboxStore leased) {
                    leased.markPublished(record.id(), nodeId, clock.instant());
                } else {
                    store.markPublished(record.id(), clock.instant());
                }
                sent++;
                published.incrementAndGet();
            } catch (RuntimeException failure) {
                // Deliberately leave the record unmarked: its lease expires and a
                // later cycle retries it. Other records in the batch still proceed.
                failures.incrementAndGet();
                lastFailure = failure;
            }
        }
        return sent;
    }

    private void loop() {
        while (running && !Thread.currentThread().isInterrupted()) {
            try {
                if (runOnce() == 0) {
                    Thread.sleep(pollInterval.toMillis());
                }
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                return;
            } catch (RuntimeException e) {
                failures.incrementAndGet();
                lastFailure = e;
                try {
                    Thread.sleep(pollInterval.toMillis());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    return;
                }
            }
        }
    }

    public boolean isRunning() {
        return running;
    }

    public String nodeId() {
        return nodeId;
    }

    public long publishedCount() {
        return published.get();
    }

    public long failureCount() {
        return failures.get();
    }

    public Throwable lastFailure() {
        return lastFailure;
    }

    @Override
    public void close() {
        running = false;
        worker.shutdownNow();
        try {
            worker.awaitTermination(2, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
