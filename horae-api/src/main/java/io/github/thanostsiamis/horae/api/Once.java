package io.github.thanostsiamis.horae.api;

import java.time.Instant;
import java.util.Optional;

/** One-shot schedule. */
public record Once(ScheduleId id, Instant fireAt) implements Schedule {

    public Once {
        if (id == null || fireAt == null) {
            throw HoraeException.invalidArgument("id and fireAt are required");
        }
    }

    public static Once at(ScheduleId id, Instant fireAt) {
        return new Once(id, fireAt);
    }

    @Override
    public Instant firstFireAt(Instant registeredAt) {
        return fireAt;
    }

    @Override
    public Optional<Instant> nextAfter(Instant previousFireAt) {
        return Optional.empty();
    }

    @Override
    public boolean repeating() {
        return false;
    }
}
