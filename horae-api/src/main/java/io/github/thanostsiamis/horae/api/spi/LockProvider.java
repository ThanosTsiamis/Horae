package io.github.thanostsiamis.horae.api.spi;

import java.time.Duration;
import java.util.Optional;

/** Pluggable distributed lock: DB, Redis, S3 or a Kubernetes Lease. */
public interface LockProvider extends AutoCloseable {

    Optional<LockHandle> tryLock(String key, String owner, Duration ttl);

    interface LockHandle extends AutoCloseable {
        String key();

        String owner();

        /** Extend the lock; returns false if the lock was lost. */
        boolean renew(Duration ttl);

        @Override
        void close();
    }

    @Override
    default void close() {
    }
}
