package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.spi.LockProvider;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;

/** Backend operations needed by a {@link LeaseHandle}; the token is the fencing value. */
@FunctionalInterface
interface RenewOperation {
    boolean renew(String key, String token, Duration ttl);
}

@FunctionalInterface
interface ReleaseOperation {
    boolean release(String key, String token);
}

/**
 * Shared handle for all lock backends. A handle is bound to one acquisition through a
 * unique fencing token, so a late release or renew can never affect a later holder.
 */
final class LeaseHandle implements LockProvider.LockHandle {

    private final String key;
    private final String owner;
    private final String token;
    private final RenewOperation renew;
    private final ReleaseOperation release;
    private final AtomicBoolean valid = new AtomicBoolean(true);
    private final AtomicBoolean released = new AtomicBoolean(false);

    LeaseHandle(String key, String owner, String token, RenewOperation renew, ReleaseOperation release) {
        this.key = Objects.requireNonNull(key, "key");
        this.owner = Objects.requireNonNull(owner, "owner");
        this.token = Objects.requireNonNull(token, "token");
        this.renew = Objects.requireNonNull(renew, "renew");
        this.release = Objects.requireNonNull(release, "release");
    }

    @Override
    public String key() {
        return key;
    }

    @Override
    public String owner() {
        return owner;
    }

    String token() {
        return token;
    }

    @Override
    public boolean renew(Duration ttl) {
        Objects.requireNonNull(ttl, "ttl");
        if (!valid.get() || ttl.isZero() || ttl.isNegative()) {
            return false;
        }
        boolean renewed = renew.renew(key, token, ttl);
        if (!renewed) {
            valid.set(false);
        }
        return renewed;
    }

    @Override
    public void close() {
        valid.set(false);
        if (released.compareAndSet(false, true)) {
            release.release(key, token);
        }
    }

    @Override
    public String toString() {
        return "LockHandle[key=" + key + ", owner=" + owner + "]";
    }
}
