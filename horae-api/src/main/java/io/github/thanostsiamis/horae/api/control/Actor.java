package io.github.thanostsiamis.horae.api.control;

import java.util.Set;

/** Identity of the caller performing a management action. */
public record Actor(String id, Set<String> roles, Set<String> tenants) {

    public Actor {
        if (id == null || id.isBlank()) {
            throw new IllegalArgumentException("actor id is required");
        }
        roles = Set.copyOf(roles);
        tenants = Set.copyOf(tenants);
    }

    public static Actor system() {
        return new Actor("system", Set.of("admin"), Set.of("*"));
    }

    public static Actor scoped(String id, Set<String> roles, String... tenants) {
        return new Actor(id, roles, Set.of(tenants));
    }

    public boolean canAccess(String tenant) {
        return tenants.contains("*") || (tenant != null && tenants.contains(tenant));
    }
}
