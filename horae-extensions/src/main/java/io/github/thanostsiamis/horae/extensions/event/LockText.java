package io.github.thanostsiamis.horae.extensions.event;

import io.github.thanostsiamis.horae.api.HoraeException;

/** Tiny validation helper shared by event publishers. */
final class LockText {
    private LockText() {
    }

    static String requireNotBlank(String value, String name) {
        if (value == null || value.isBlank()) {
            throw HoraeException.invalidArgument(name + " must not be blank");
        }
        return value;
    }
}
