package io.github.thanostsiamis.horae.api.control;

import java.time.Instant;
import java.util.List;

/** Append-only audit trail for management operations. */
public interface AuditStore extends AutoCloseable {

    void append(AuditEvent event);

    List<AuditEvent> list(String tenant, Instant since, int limit);

    default List<AuditEvent> list(String tenant, Instant since, int limit, long offset) {
        return list(tenant, since, limit).stream().skip(Math.max(0, offset)).toList();
    }

    @Override
    default void close() {
    }
}
