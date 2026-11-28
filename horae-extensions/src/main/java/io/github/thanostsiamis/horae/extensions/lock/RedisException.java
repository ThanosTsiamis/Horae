package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.HoraeException;

/** Redis protocol or command failure. */
public final class RedisException extends HoraeException {

    public RedisException(String message) {
        super("REDIS_ERROR", message);
    }

    public RedisException(String message, Throwable cause) {
        super("REDIS_ERROR", message, cause);
    }
}
