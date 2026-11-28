package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.LockProvider;
import software.amazon.awssdk.core.sync.RequestBody;
import software.amazon.awssdk.services.s3.S3Client;
import software.amazon.awssdk.services.s3.model.DeleteObjectRequest;
import software.amazon.awssdk.services.s3.model.GetObjectRequest;
import software.amazon.awssdk.services.s3.model.PutObjectRequest;
import software.amazon.awssdk.services.s3.model.S3Exception;

import java.nio.charset.StandardCharsets;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.util.Base64;
import java.util.Objects;
import java.util.Optional;

/**
 * S3-backed locks built on conditional writes ({@code If-None-Match: *} to create and
 * {@code If-Match: <ETag>} to renew/delete). The object body carries the fencing token
 * and an expiry instant; S3 itself has no TTL, so expired objects are treated as free.
 *
 * <p>The supplied {@link S3Client} must be configured explicitly (region, endpoint,
 * credentials); this provider never looks up ambient credentials. The bucket must
 * support conditional writes and the client clock must be reasonably synchronized.
 */
public final class S3LockProvider implements LockProvider {

    private static final String DEFAULT_PREFIX = "horae/locks/";
    private static final String VERSION = "v1";

    private final S3Client s3;
    private final String bucket;
    private final String prefix;
    private final Clock clock;
    private final int maxAttempts;

    private S3LockProvider(S3Client s3, String bucket, String prefix, Clock clock, int maxAttempts) {
        this.s3 = s3;
        this.bucket = bucket;
        this.prefix = prefix;
        this.clock = clock;
        this.maxAttempts = maxAttempts;
    }

    public static Builder builder(S3Client s3, String bucket) {
        return new Builder(s3, bucket);
    }

    @Override
    public Optional<LockHandle> tryLock(String key, String owner, Duration ttl) {
        LockTokens.requireText(key, "key");
        LockTokens.requireText(owner, "owner");
        LockTokens.requirePositive(ttl);
        String objectKey = objectKey(key);
        String token = LockTokens.newToken(owner);
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            Optional<Record> current = read(objectKey);
            Instant now = clock.instant();
            boolean written;
            if (current.isEmpty()) {
                written = write(objectKey, null, token, now.plus(ttl));
            } else {
                Record record = current.get();
                if (!record.isExpired(now)) {
                    return Optional.empty();
                }
                written = write(objectKey, record.etag(), token, now.plus(ttl));
            }
            if (written) {
                return Optional.of(new LeaseHandle(key, owner, token, this::renew, this::release));
            }
        }
        return Optional.empty();
    }

    private boolean renew(String key, String token, Duration ttl) {
        String objectKey = objectKey(key);
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            Optional<Record> current = read(objectKey);
            if (current.isEmpty()) {
                return false;
            }
            Record record = current.get();
            Instant now = clock.instant();
            if (!record.token().equals(token) || record.isExpired(now)) {
                return false;
            }
            if (write(objectKey, record.etag(), token, now.plus(ttl))) {
                return true;
            }
        }
        return false;
    }

    private boolean release(String key, String token) {
        String objectKey = objectKey(key);
        for (int attempt = 0; attempt < maxAttempts; attempt++) {
            Optional<Record> current = read(objectKey);
            if (current.isEmpty()) {
                return true;
            }
            Record record = current.get();
            if (!record.token().equals(token)) {
                return false;
            }
            try {
                s3.deleteObject(DeleteObjectRequest.builder()
                        .bucket(bucket).key(objectKey).ifMatch(record.etag()).build());
                return true;
            } catch (S3Exception e) {
                if (e.statusCode() == 404) {
                    return true;
                }
                if (e.statusCode() == 412) {
                    continue;
                }
                throw failure("delete", key, e);
            }
        }
        return false;
    }

    private Optional<Record> read(String objectKey) {
        try {
            var response = s3.getObjectAsBytes(GetObjectRequest.builder()
                    .bucket(bucket).key(objectKey).build());
            String body = new String(response.asByteArray(), StandardCharsets.UTF_8);
            return Optional.of(parse(body, response.response().eTag()));
        } catch (S3Exception e) {
            if (e.statusCode() == 404) {
                return Optional.empty();
            }
            throw failure("read", objectKey, e);
        }
    }

    private boolean write(String objectKey, String expectedEtag, String token, Instant expiresAt) {
        PutObjectRequest.Builder request = PutObjectRequest.builder()
                .bucket(bucket).key(objectKey).contentType("text/plain");
        if (expectedEtag == null) {
            request.ifNoneMatch("*");
        } else {
            request.ifMatch(expectedEtag);
        }
        String body = VERSION + "|" + token + "|" + expiresAt.toEpochMilli();
        try {
            s3.putObject(request.build(), RequestBody.fromBytes(body.getBytes(StandardCharsets.UTF_8)));
            return true;
        } catch (S3Exception e) {
            if (e.statusCode() == 412) {
                return false;
            }
            throw failure("write", objectKey, e);
        }
    }

    private String objectKey(String key) {
        String encoded = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(key.getBytes(StandardCharsets.UTF_8));
        return prefix + encoded;
    }

    private static Record parse(String body, String etag) {
        String[] parts = body.split("\\|", -1);
        if (parts.length != 3 || !VERSION.equals(parts[0])) {
            throw new HoraeException("S3_LOCK_ERROR", "Unrecognized S3 lock record: " + body);
        }
        try {
            return new Record(parts[1], Instant.ofEpochMilli(Long.parseLong(parts[2])), etag);
        } catch (NumberFormatException e) {
            throw new HoraeException("S3_LOCK_ERROR", "Invalid S3 lock expiry: " + body, e);
        }
    }

    private static HoraeException failure(String operation, String key, S3Exception cause) {
        String detail = cause.awsErrorDetails() == null
                ? cause.toString()
                : cause.awsErrorDetails().errorCode();
        return new HoraeException("S3_LOCK_ERROR",
                "S3 lock " + operation + " failed for " + key + ": " + detail, cause);
    }

    private record Record(String token, Instant expiresAt, String etag) {
        boolean isExpired(Instant now) {
            return !expiresAt.isAfter(now);
        }
    }

    /** All collaborators are explicit; no ambient AWS configuration is used. */
    public static final class Builder {
        private final S3Client s3;
        private final String bucket;
        private String prefix = DEFAULT_PREFIX;
        private Clock clock = Clock.systemUTC();
        private int maxAttempts = 3;

        private Builder(S3Client s3, String bucket) {
            this.s3 = Objects.requireNonNull(s3, "s3");
            this.bucket = LockTokens.requireText(bucket, "bucket");
        }

        public Builder prefix(String prefix) {
            this.prefix = Objects.requireNonNull(prefix, "prefix");
            return this;
        }

        public Builder clock(Clock clock) {
            this.clock = Objects.requireNonNull(clock, "clock");
            return this;
        }

        public Builder maxAttempts(int maxAttempts) {
            if (maxAttempts < 1) {
                throw HoraeException.invalidArgument("maxAttempts must be at least 1");
            }
            this.maxAttempts = maxAttempts;
            return this;
        }

        public S3LockProvider build() {
            return new S3LockProvider(s3, bucket, prefix, clock, maxAttempts);
        }
    }
}
