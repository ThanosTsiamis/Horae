package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.spi.LockProvider;
import io.github.thanostsiamis.horae.extensions.support.MutableClock;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InMemoryLockProviderTest {

    private static final Duration TTL = Duration.ofSeconds(30);

    @Test
    void acquiringAKeyIsExclusiveUntilRelease() {
        InMemoryLockProvider provider = new InMemoryLockProvider();
        Optional<LockProvider.LockHandle> first = provider.tryLock("job-1", "worker-a", TTL);
        assertThat(first).isPresent();
        assertThat(first.get().key()).isEqualTo("job-1");
        assertThat(first.get().owner()).isEqualTo("worker-a");
        assertThat(provider.tryLock("job-1", "worker-b", TTL)).isEmpty();
        assertThat(provider.isLocked("job-1")).isTrue();

        first.get().close();
        assertThat(provider.isLocked("job-1")).isFalse();
        assertThat(provider.tryLock("job-1", "worker-b", TTL)).isPresent();
    }

    @Test
    void expiredLeaseCanBeTakenOverAndRenewOfLostLockFails() {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        InMemoryLockProvider provider = new InMemoryLockProvider(clock);
        LockProvider.LockHandle stale = provider.tryLock("job-2", "worker-a", Duration.ofSeconds(5)).orElseThrow();

        clock.advance(Duration.ofSeconds(6));
        assertThat(provider.isLocked("job-2")).isFalse();
        assertThat(stale.renew(Duration.ofSeconds(10))).isFalse();
        LockProvider.LockHandle fresh = provider.tryLock("job-2", "worker-b", Duration.ofSeconds(5)).orElseThrow();

        // A late close from the expired holder must not release the new holder's lease.
        stale.close();
        assertThat(provider.isLocked("job-2")).isTrue();
        assertThat(provider.tryLock("job-2", "worker-c", TTL)).isEmpty();
        assertThat(fresh.renew(TTL)).isTrue();
    }

    @Test
    void renewExtendsExpiryAndCloseIsIdempotent() {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        InMemoryLockProvider provider = new InMemoryLockProvider(clock);
        LockProvider.LockHandle handle = provider.tryLock("job-3", "worker-a", Duration.ofSeconds(3)).orElseThrow();

        clock.advance(Duration.ofSeconds(2));
        assertThat(handle.renew(Duration.ofSeconds(10))).isTrue();
        clock.advance(Duration.ofSeconds(5));
        assertThat(provider.isLocked("job-3")).isTrue();
        assertThat(provider.tryLock("job-3", "worker-b", TTL)).isEmpty();

        handle.close();
        handle.close();
        assertThat(provider.tryLock("job-3", "worker-b", TTL)).isPresent();
    }

    @Test
    void invalidArgumentsAreRejected() {
        InMemoryLockProvider provider = new InMemoryLockProvider();
        assertThatThrownBy(() -> provider.tryLock(" ", "owner", TTL))
                .isInstanceOf(RuntimeException.class);
        assertThatThrownBy(() -> provider.tryLock("key", "owner", Duration.ZERO))
                .isInstanceOf(RuntimeException.class);
    }
}
