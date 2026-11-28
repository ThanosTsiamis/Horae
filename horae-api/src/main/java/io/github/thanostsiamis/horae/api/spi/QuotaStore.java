package io.github.thanostsiamis.horae.api.spi;

import java.time.Duration;
import java.time.Instant;

/**
 * Shared quota counter. Implementations must make the increment atomic across
 * every pod that touches the same tenant and window.
 */
public interface QuotaStore extends AutoCloseable {

    QuotaDecision tryAcquire(String tenant, Instant windowStart, Duration window, int limit);

    @Override
    default void close() {
    }
}
