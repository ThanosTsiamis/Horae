package io.github.thanostsiamis.horae.extensions.lock;

import io.github.thanostsiamis.horae.api.HoraeException;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Base64;
import java.util.Objects;
import java.util.UUID;

/** Shared lease-value helpers: every acquisition gets a value no other holder can forge. */
final class LockTokens {

    private LockTokens() {
    }

    static String newToken(String owner) {
        Objects.requireNonNull(owner, "owner");
        String encodedOwner = Base64.getUrlEncoder().withoutPadding()
                .encodeToString(owner.getBytes(StandardCharsets.UTF_8));
        return encodedOwner + "." + UUID.randomUUID();
    }

    static Duration requirePositive(Duration ttl) {
        Objects.requireNonNull(ttl, "ttl");
        if (ttl.isZero() || ttl.isNegative()) {
            throw HoraeException.invalidArgument("lock ttl must be positive");
        }
        return ttl;
    }

    static String requireText(String value, String name) {
        Objects.requireNonNull(value, name);
        if (value.isBlank()) {
            throw HoraeException.invalidArgument(name + " must not be blank");
        }
        return value;
    }
}
