package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.spi.LockProvider;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisLockProviderTest {

    @Test
    void acquireReleaseUsesAtomicSetNxAndConditionalDelete() throws IOException {
        try (FakeRedisServer redis = new FakeRedisServer();
             RedisLockProvider provider = RedisLockProvider.create("127.0.0.1", redis.port())) {
            LockProvider.LockHandle first = provider.tryLock("alpha", "worker-a", Duration.ofSeconds(10))
                    .orElseThrow();
            assertThat(first.key()).isEqualTo("alpha");
            assertThat(provider.tryLock("alpha", "worker-b", Duration.ofSeconds(10))).isEmpty();
            assertThat(redis.value("horae:lock:alpha")).startsWith("d29ya2VyLWE.");

            first.close();
            LockProvider.LockHandle second = provider.tryLock("alpha", "worker-b", Duration.ofSeconds(10))
                    .orElseThrow();
            assertThat(redis.value("horae:lock:alpha")).startsWith("d29ya2VyLWI.");
            assertThat(second.renew(Duration.ofSeconds(10))).isTrue();
        }
    }

    @Test
    void renewalExtendsAnActiveLease() throws IOException {
        try (FakeRedisServer redis = new FakeRedisServer();
             RedisLockProvider provider = RedisLockProvider.create("127.0.0.1", redis.port())) {
            LockProvider.LockHandle handle = provider.tryLock("beta", "worker-a", Duration.ofMillis(300))
                    .orElseThrow();
            assertThat(handle.renew(Duration.ofSeconds(5))).isTrue();
            sleep(400);
            assertThat(handle.renew(Duration.ofSeconds(5))).isTrue();
            assertThat(provider.tryLock("beta", "worker-b", Duration.ofSeconds(5))).isEmpty();
        }
    }

    @Test
    void expiredLockCannotBeRenewedAndLateReleaseDoesNotDeleteNewHolder() throws IOException {
        try (FakeRedisServer redis = new FakeRedisServer();
             RedisLockProvider provider = RedisLockProvider.create("127.0.0.1", redis.port())) {
            LockProvider.LockHandle stale = provider.tryLock("gamma", "worker-a", Duration.ofMillis(120))
                    .orElseThrow();
            sleep(250);
            assertThat(stale.renew(Duration.ofSeconds(10))).isFalse();

            LockProvider.LockHandle fresh = provider.tryLock("gamma", "worker-b", Duration.ofSeconds(10))
                    .orElseThrow();
            String freshToken = redis.value("horae:lock:gamma");
            stale.close();
            assertThat(redis.value("horae:lock:gamma")).isEqualTo(freshToken);
            assertThat(fresh.renew(Duration.ofSeconds(10))).isTrue();
            assertThat(provider.tryLock("gamma", "worker-c", Duration.ofSeconds(10))).isEmpty();
        }
    }

    @Test
    void invalidTtlIsRejected() throws IOException {
        try (FakeRedisServer redis = new FakeRedisServer();
             RedisLockProvider provider = RedisLockProvider.create("127.0.0.1", redis.port())) {
            assertThatThrownBy(() -> provider.tryLock("key", "owner", Duration.ZERO))
                    .isInstanceOf(RuntimeException.class);
        }
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(e);
        }
    }
}
