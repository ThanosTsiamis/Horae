package io.github.thanostsiamis.horae.api.spi;

import java.util.List;

/** Transactional outbox store. */
public interface OutboxStore extends AutoCloseable {

    void append(OutboxRecord record);

    List<OutboxRecord> pending(int limit);

    void markPublished(String id, java.time.Instant publishedAt);

    @Override
    default void close() {
    }
}
