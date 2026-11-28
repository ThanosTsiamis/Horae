package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.spi.LockProvider;

import java.time.Duration;
import java.util.Objects;
import java.util.Optional;

/**
 * Redis-backed locks using a small built-in RESP2 client (no ambient driver needed).
 *
 * <p>Acquisition is atomic ({@code SET key token NX PX ttlMillis}); renew and release are
 * Lua scripts that compare the fencing token before acting, so a handle whose lease
 * expired can never renew or delete a newer holder's lock. Renew additionally requires
 * a positive PTTL: once the key has expired, renew reports a lost lock.
 */
public final class RedisLockProvider implements LockProvider {

    private static final String DEFAULT_PREFIX = "horae:lock:";

    private static final String RENEW_SCRIPT =
            "local v = redis.call('GET', KEYS[1]) " +
            "if v == ARGV[1] and redis.call('PTTL', KEYS[1]) > 0 then " +
            "return redis.call('PEXPIRE', KEYS[1], ARGV[2]) end " +
            "return 0";

    private static final String RELEASE_SCRIPT =
            "if redis.call('GET', KEYS[1]) == ARGV[1] then " +
            "return redis.call('DEL', KEYS[1]) end " +
            "return 0";

    private final RespClient client;
    private final String keyPrefix;

    private RedisLockProvider(RespClient client, String keyPrefix) {
        this.client = client;
        this.keyPrefix = keyPrefix;
    }

    public static RedisLockProvider create(String host, int port) {
        return builder(host, port).build();
    }

    public static Builder builder(String host, int port) {
        return new Builder(host, port);
    }

    @Override
    public Optional<LockHandle> tryLock(String key, String owner, Duration ttl) {
        LockTokens.requireText(key, "key");
        LockTokens.requireText(owner, "owner");
        LockTokens.requirePositive(ttl);
        long millis = ttl.toMillis();
        if (millis < 1) {
            throw io.github.thanostsiamis.horae.api.HoraeException.invalidArgument(
                    "lock ttl must be at least one millisecond");
        }
        String redisKey = keyPrefix + key;
        String token = LockTokens.newToken(owner);
        Object reply = client.command("SET", redisKey, token, "NX", "PX", Long.toString(millis));
        if ("OK".equals(reply)) {
            return Optional.of(new LeaseHandle(key, owner, token, this::renew, this::release));
        }
        if (reply == null) {
            return Optional.empty();
        }
        throw new RedisException("Unexpected SET reply: " + reply);
    }

    private boolean renew(String key, String token, Duration ttl) {
        long millis = ttl.toMillis();
        if (millis < 1) {
            return false;
        }
        Object reply = client.eval(RENEW_SCRIPT, 1, keyPrefix + key, token, Long.toString(millis));
        return Long.valueOf(1L).equals(reply);
    }

    private boolean release(String key, String token) {
        Object reply = client.eval(RELEASE_SCRIPT, 1, keyPrefix + key, token);
        return Long.valueOf(1L).equals(reply);
    }

    @Override
    public void close() {
        client.close();
    }

    /** Explicit connection configuration; never reads environment or system properties. */
    public static final class Builder {
        private final String host;
        private final int port;
        private String keyPrefix = DEFAULT_PREFIX;
        private int connectTimeoutMillis = 2_000;
        private int readTimeoutMillis = 2_000;

        private Builder(String host, int port) {
            this.host = LockTokens.requireText(host, "host");
            if (port < 1 || port > 65_535) {
                throw io.github.thanostsiamis.horae.api.HoraeException.invalidArgument("invalid Redis port");
            }
            this.port = port;
        }

        public Builder keyPrefix(String keyPrefix) {
            this.keyPrefix = Objects.requireNonNull(keyPrefix, "keyPrefix");
            return this;
        }

        public Builder connectTimeoutMillis(int connectTimeoutMillis) {
            if (connectTimeoutMillis < 1) {
                throw io.github.thanostsiamis.horae.api.HoraeException.invalidArgument("connect timeout must be positive");
            }
            this.connectTimeoutMillis = connectTimeoutMillis;
            return this;
        }

        public Builder readTimeoutMillis(int readTimeoutMillis) {
            if (readTimeoutMillis < 1) {
                throw io.github.thanostsiamis.horae.api.HoraeException.invalidArgument("read timeout must be positive");
            }
            this.readTimeoutMillis = readTimeoutMillis;
            return this;
        }

        public RedisLockProvider build() {
            return new RedisLockProvider(
                    new RespClient(host, port, connectTimeoutMillis, readTimeoutMillis), keyPrefix);
        }
    }
}
