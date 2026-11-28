package io.github.thanostsiamis.horae.api;

import java.time.Instant;
import java.util.Objects;
import java.util.Optional;

/**
 * Namespaces a schedule id with a tenant so two tenants can never collide in a
 * shared job store. The tenant remains a first-class field on {@link JobId}.
 */
public final class TenantScopedSchedule implements Schedule {

    private final Schedule delegate;
    private final ScheduleId id;

    public TenantScopedSchedule(Schedule delegate, String tenant) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        Objects.requireNonNull(tenant, "tenant");
        if (tenant.isBlank()) {
            throw HoraeException.invalidArgument("tenant must not be blank");
        }
        String namespaced = tenant + "/" + delegate.id().value();
        if (namespaced.length() > 200) {
            throw HoraeException.invalidArgument("tenant-scoped schedule id is too long");
        }
        this.id = ScheduleId.of(namespaced);
    }

    public Schedule delegate() {
        return delegate;
    }

    @Override
    public ScheduleId id() {
        return id;
    }

    @Override
    public Instant firstFireAt(Instant registeredAt) {
        return delegate.firstFireAt(registeredAt);
    }

    @Override
    public Optional<Instant> nextAfter(Instant previousFireAt) {
        return delegate.nextAfter(previousFireAt);
    }

    @Override
    public boolean repeating() {
        return delegate.repeating();
    }
}
