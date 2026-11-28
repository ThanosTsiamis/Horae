package io.github.thanostsiamis.horae.api.control;

import java.util.Set;

/** Default role model: admin everything, operator write/replay, viewer read only. */
public interface RbacPolicy {

    boolean allowed(Actor actor, Permission permission, String tenant);

    static RbacPolicy defaultPolicy() {
        return (actor, permission, tenant) -> {
            Set<String> roles = actor.roles();
            if (roles.contains("admin")) {
                return true;
            }
            if (tenant == null || !actor.canAccess(tenant)) {
                return false; // fail closed: a role alone never grants cross-tenant access
            }
            if (roles.contains("operator")) {
                return permission != Permission.AUDIT_READ;
            }
            return roles.contains("viewer") && (permission == Permission.SCHEDULE_READ);
        };
    }
}
