package io.github.thanostsiamis.horae.api.failure;

import java.time.Instant;

public record ReplayResult(String deadId, boolean accepted, Instant notBefore, String message) {

    public static ReplayResult accepted(String deadId, Instant notBefore) {
        return new ReplayResult(deadId, true, notBefore, "replayed");
    }

    public static ReplayResult rejected(String deadId, String message) {
        return new ReplayResult(deadId, false, null, message);
    }
}
