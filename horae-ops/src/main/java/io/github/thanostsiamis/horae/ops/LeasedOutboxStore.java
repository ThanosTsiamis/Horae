package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.spi.OutboxRecord;
import io.github.thanostsiamis.horae.api.spi.OutboxStore;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

/**
 * Optional extension of {@link OutboxStore} that adds atomic, leased claiming.
 *
 * <p>The shared SPI only exposes {@code pending} plus an unconditional
 * {@code markPublished}, which is enough for one relay but lets two relays race.
 * Stores implementing this interface let {@link OutboxRelay} claim a batch with a
 * short lease, so several nodes can drain the same outbox concurrently without
 * publishing the same row twice. A node that dies mid-batch loses its lease and
 * another node reclaims the row: delivery is therefore at-least-once, never
 * lost, and publishers should be idempotent.</p>
 */
public interface LeasedOutboxStore extends OutboxStore {

    /**
     * Atomically claim up to {@code limit} unpublished records for {@code nodeId}
     * until {@code now.plus(leaseDuration)}. Records already leased by a live
     * lease are skipped; records whose lease expired are reclaimable.
     */
    List<OutboxRecord> claim(int limit, String nodeId, Duration leaseDuration, Instant now);

    /** Mark a record published only while {@code nodeId} still holds its lease. */
    boolean markPublished(String id, String nodeId, Instant publishedAt);
}
