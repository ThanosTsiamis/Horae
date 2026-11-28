package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.OutboxRecord;
import io.github.thanostsiamis.horae.api.spi.OutboxStore;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * In-process transactional outbox for tests and single-node services.
 *
 * <p>Every operation is synchronized, so {@code append}, {@code pending},
 * {@code claim} and {@code markPublished} are atomic with respect to each other.
 * Several relay nodes sharing one instance cannot double-claim a record.</p>
 */
public final class InMemoryOutboxStore implements LeasedOutboxStore {

    private record Entry(OutboxRecord record, String leaseOwner, Instant leaseUntil) {
    }

    private final Map<String, Entry> records = new LinkedHashMap<>();
    private final java.time.Clock clock;

    public InMemoryOutboxStore() {
        this(java.time.Clock.systemUTC());
    }

    public InMemoryOutboxStore(java.time.Clock clock) {
        this.clock = java.util.Objects.requireNonNull(clock, "clock");
    }

    @Override
    public synchronized void append(OutboxRecord record) {
        Objects.requireNonNull(record, "record");
        Entry existing = records.get(record.id());
        if (existing != null) {
            if (!existing.record().equals(record)) {
                throw HoraeException.alreadyExists("outbox id already used with different content: " + record.id());
            }
            return; // idempotent retry after a rolled-back transaction
        }
        records.put(record.id(), new Entry(record, null, null));
    }

    @Override
    public synchronized List<OutboxRecord> pending(int limit) {
        checkLimit(limit);
        Instant now = clock.instant();
        return candidates(now, limit).stream().map(Entry::record).toList();
    }

    @Override
    public synchronized void markPublished(String id, Instant publishedAt) {
        Objects.requireNonNull(id, "id");
        Entry entry = records.get(id);
        if (entry == null) {
            throw HoraeException.notFound("unknown outbox record: " + id);
        }
        records.put(id, new Entry(published(entry.record(), publishedAt), null, null));
    }

    @Override
    public synchronized List<OutboxRecord> claim(int limit, String nodeId, Duration leaseDuration, Instant now) {
        checkLimit(limit);
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(leaseDuration, "leaseDuration");
        Objects.requireNonNull(now, "now");
        if (leaseDuration.isNegative()) {
            throw HoraeException.invalidArgument("leaseDuration must not be negative");
        }
        Instant until = now.plus(leaseDuration);
        List<OutboxRecord> claimed = new ArrayList<>();
        for (Entry entry : candidates(now, limit)) {
            records.put(entry.record().id(), new Entry(entry.record(), nodeId, until));
            claimed.add(entry.record());
        }
        return List.copyOf(claimed);
    }

    @Override
    public synchronized boolean markPublished(String id, String nodeId, Instant publishedAt) {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(nodeId, "nodeId");
        Entry entry = records.get(id);
        if (entry == null || !entry.record().pending()
                || !nodeId.equals(entry.leaseOwner())
                || entry.leaseUntil() == null
                || !entry.leaseUntil().isAfter(clock.instant())) {
            return false;
        }
        records.put(id, new Entry(published(entry.record(), publishedAt), null, null));
        return true;
    }

    public synchronized Optional<OutboxRecord> find(String id) {
        Entry entry = records.get(id);
        return Optional.ofNullable(entry == null ? null : entry.record());
    }

    public synchronized int size() {
        return records.size();
    }

    public synchronized long publishedCount() {
        return records.values().stream().filter(entry -> !entry.record().pending()).count();
    }

    public synchronized void clear() {
        records.clear();
    }

    private List<Entry> candidates(Instant now, int limit) {
        return records.values().stream()
                .filter(entry -> entry.record().pending())
                .filter(entry -> !isLeased(entry, now))
                .sorted(Comparator.comparing((Entry entry) -> entry.record().createdAt())
                        .thenComparing(entry -> entry.record().id()))
                .limit(limit)
                .toList();
    }

    private static boolean isLeased(Entry entry, Instant now) {
        return entry.leaseOwner() != null
                && entry.leaseUntil() != null
                && entry.leaseUntil().isAfter(now);
    }

    private OutboxRecord published(OutboxRecord record, Instant publishedAt) {
        return new OutboxRecord(record.id(), record.topic(), record.headers(), record.payload(),
                record.createdAt(), publishedAt == null ? clock.instant() : publishedAt);
    }

    private static void checkLimit(int limit) {
        if (limit < 1) {
            throw HoraeException.invalidArgument("limit must be at least 1");
        }
    }
}
