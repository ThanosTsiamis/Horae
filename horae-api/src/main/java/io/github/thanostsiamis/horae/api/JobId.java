package io.github.thanostsiamis.horae.api;

import java.util.Objects;

/**
 * Typed identity of a job definition: namespace, name and optional tenant.
 * The tenant is a first-class dimension so metrics, stores and dashboards can
 * be scoped without inventing naming conventions.
 */
public record JobId(String group, String name, String tenant) {

    public static final String DEFAULT_GROUP = "default";
    public static final String DEFAULT_TENANT = "";

    public JobId {
        Objects.requireNonNull(group, "group");
        Objects.requireNonNull(name, "name");
        tenant = tenant == null ? DEFAULT_TENANT : tenant;
        if (group.isBlank() || name.isBlank()) {
            throw HoraeException.invalidArgument("job group and name must not be blank");
        }
        if (group.length() > 200 || name.length() > 200 || tenant.length() > 200) {
            throw HoraeException.invalidArgument("job group, name and tenant must be at most 200 characters");
        }
    }

    public JobId(String group, String name) {
        this(group, name, DEFAULT_TENANT);
    }

    public static JobId of(String name) {
        return new JobId(DEFAULT_GROUP, name);
    }

    public static JobId named(String group, String name) {
        return new JobId(group, name);
    }

    public static JobId tenant(String group, String name, String tenant) {
        return new JobId(group, name, tenant);
    }

    public boolean isDefaultGroup() {
        return DEFAULT_GROUP.equals(group);
    }

    public boolean hasTenant() {
        return !DEFAULT_TENANT.equals(tenant);
    }

    @Override
    public String toString() {
        StringBuilder result = new StringBuilder();
        if (hasTenant()) {
            result.append(tenant).append('/');
        }
        result.append(isDefaultGroup() ? name : group + ":" + name);
        return result.toString();
    }
}
