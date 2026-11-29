package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.LockProvider;
import io.github.thanostsiamis.horae.extensions.support.MutableClock;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class KubernetesLeaseLockProviderTest {

    private static KubernetesLeaseLockProvider provider(FakeKubernetesServer server, MutableClock clock) {
        return KubernetesLeaseLockProvider
                .builder(URI.create("http://127.0.0.1:" + server.port()), "test-token")
                .namespace("test-ns")
                .clock(clock)
                .requestTimeout(Duration.ofSeconds(2))
                .build();
    }

    @Test
    void createIsExclusiveAndConditionalDeleteReleasesTheLease() throws IOException {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        try (FakeKubernetesServer api = new FakeKubernetesServer()) {
            KubernetesLeaseLockProvider provider = provider(api, clock);
            LockProvider.LockHandle first = provider.tryLock("job-1", "worker-a", Duration.ofSeconds(30))
                    .orElseThrow();
            assertThat(api.holder()).startsWith("d29ya2VyLWE.");
            assertThat(api.lastAuthorization()).isEqualTo("Bearer test-token");
            assertThat(provider.tryLock("job-1", "worker-b", Duration.ofSeconds(30))).isEmpty();

            first.close();
            assertThat(api.holder()).isNull();
            assertThat(provider.tryLock("job-1", "worker-b", Duration.ofSeconds(30))).isPresent();
        }
    }

    @Test
    void expiredLeaseIsTakenOverAndOldHandleCannotRenewOrDeleteIt() throws IOException {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        try (FakeKubernetesServer api = new FakeKubernetesServer()) {
            KubernetesLeaseLockProvider provider = provider(api, clock);
            LockProvider.LockHandle stale = provider.tryLock("job-2", "worker-a", Duration.ofSeconds(5))
                    .orElseThrow();
            clock.advance(Duration.ofSeconds(6));
            assertThat(stale.renew(Duration.ofSeconds(30))).isFalse();

            LockProvider.LockHandle fresh = provider.tryLock("job-2", "worker-b", Duration.ofSeconds(30))
                    .orElseThrow();
            String holder = api.holder();
            stale.close();
            assertThat(api.holder()).isEqualTo(holder);
            assertThat(fresh.renew(Duration.ofSeconds(30))).isTrue();
            assertThat(provider.tryLock("job-2", "worker-c", Duration.ofSeconds(30))).isEmpty();
        }
    }

    @Test
    void resourceVersionConflictIsRetried() throws IOException {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        try (FakeKubernetesServer api = new FakeKubernetesServer()) {
            KubernetesLeaseLockProvider provider = provider(api, clock);
            api.failNextPut();
            assertThat(provider.tryLock("job-3", "worker-a", Duration.ofSeconds(5))).isPresent();
            assertThat(api.holder()).startsWith("d29ya2VyLWE.");
        }
    }

    @Test
    void apiFailuresAndMalformedLeasesAreReportedNotTreatedAsFreeLocks() throws IOException {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        try (FakeKubernetesServer api = new FakeKubernetesServer()) {
            KubernetesLeaseLockProvider provider = provider(api, clock);

            api.failNextGet(500, "boom");
            assertThatThrownBy(() -> provider.tryLock("job-4", "worker-a", Duration.ofSeconds(5)))
                    .isInstanceOf(HoraeException.class)
                    .hasFieldOrPropertyWithValue("code", "K8S_LOCK_ERROR")
                    .hasMessageContaining("500");

            api.failNextGet(200, "not-json");
            assertThatThrownBy(() -> provider.tryLock("job-4", "worker-a", Duration.ofSeconds(5)))
                    .isInstanceOf(HoraeException.class)
                    .hasFieldOrPropertyWithValue("code", "K8S_LOCK_ERROR")
                    .hasMessageContaining("Cannot parse Lease JSON");
        }
    }
}
