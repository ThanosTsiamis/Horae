package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.LockProvider;
import io.github.thanostsiamis.horae.extensions.support.MutableClock;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.auth.credentials.AwsBasicCredentials;
import software.amazon.awssdk.auth.credentials.StaticCredentialsProvider;
import software.amazon.awssdk.core.checksums.RequestChecksumCalculation;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.s3.S3Client;

import java.io.IOException;
import java.net.URI;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Objects;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class S3LockProviderTest {

    private static S3Client client(FakeS3Server server) {
        return S3Client.builder()
                .region(Region.US_EAST_1)
                .endpointOverride(URI.create("http://127.0.0.1:" + server.port()))
                .credentialsProvider(StaticCredentialsProvider.create(
                        AwsBasicCredentials.create("test-key", "test-secret")))
                .forcePathStyle(true)
                .requestChecksumCalculation(RequestChecksumCalculation.WHEN_REQUIRED)
                .build();
    }

    private static String objectKey(String key) {
        return "horae/locks/" + Base64.getUrlEncoder().withoutPadding()
                .encodeToString(key.getBytes(java.nio.charset.StandardCharsets.UTF_8));
    }

    @Test
    void conditionalPutGivesMutualExclusionAndConditionalDeleteReleases() throws IOException {
        try (FakeS3Server s3 = new FakeS3Server(); S3Client client = client(s3)) {
            S3LockProvider provider = S3LockProvider.builder(client, "test-bucket").build();
            LockProvider.LockHandle first = provider.tryLock("job-1", "worker-a", Duration.ofSeconds(30))
                    .orElseThrow();
            assertThat(s3.exists(objectKey("job-1"))).isTrue();
            assertThat(provider.tryLock("job-1", "worker-b", Duration.ofSeconds(30))).isEmpty();

            first.close();
            assertThat(s3.exists(objectKey("job-1"))).isFalse();
            assertThat(provider.tryLock("job-1", "worker-b", Duration.ofSeconds(30))).isPresent();
        }
    }

    @Test
    void expiredObjectCanBeTakenOverAndOldHandleCannotReleaseOrRenew() throws IOException {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        try (FakeS3Server s3 = new FakeS3Server(); S3Client client = client(s3)) {
            S3LockProvider provider = S3LockProvider.builder(client, "test-bucket").clock(clock).build();
            LockProvider.LockHandle stale = provider.tryLock("job-2", "worker-a", Duration.ofSeconds(5))
                    .orElseThrow();
            clock.advance(Duration.ofSeconds(6));

            assertThat(stale.renew(Duration.ofSeconds(30))).isFalse();
            LockProvider.LockHandle fresh = provider.tryLock("job-2", "worker-b", Duration.ofSeconds(30))
                    .orElseThrow();
            stale.close();
            assertThat(s3.exists(objectKey("job-2"))).isTrue();
            assertThat(fresh.renew(Duration.ofSeconds(30))).isTrue();
            assertThat(provider.tryLock("job-2", "worker-c", Duration.ofSeconds(30))).isEmpty();
        }
    }

    @Test
    void renewExtendsTheExpiryRecord() throws IOException {
        MutableClock clock = new MutableClock(Instant.parse("2026-01-01T00:00:00Z"));
        try (FakeS3Server s3 = new FakeS3Server(); S3Client client = client(s3)) {
            S3LockProvider provider = S3LockProvider.builder(client, "test-bucket").clock(clock).build();
            LockProvider.LockHandle handle = provider.tryLock("job-3", "worker-a", Duration.ofSeconds(3))
                    .orElseThrow();
            clock.advance(Duration.ofSeconds(2));
            assertThat(handle.renew(Duration.ofSeconds(30))).isTrue();
            clock.advance(Duration.ofSeconds(5));
            assertThat(provider.tryLock("job-3", "worker-b", Duration.ofSeconds(30))).isEmpty();
            assertThat(Objects.requireNonNull(handle).renew(Duration.ofSeconds(30))).isTrue();
        }
    }

    @Test
    void corruptLockObjectIsRejectedInsteadOfTreatingTheLockAsFree() throws IOException {
        try (FakeS3Server s3 = new FakeS3Server(); S3Client client = client(s3)) {
            s3.putRaw(objectKey("corrupt"), "v2|token|12345");
            S3LockProvider provider = S3LockProvider.builder(client, "test-bucket").build();

            assertThatThrownBy(() -> provider.tryLock("corrupt", "worker-a", Duration.ofSeconds(30)))
                    .isInstanceOf(HoraeException.class)
                    .hasFieldOrPropertyWithValue("code", "S3_LOCK_ERROR")
                    .hasMessageContaining("Unrecognized S3 lock record");
        }
    }
}
