package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.AuditEvent;
import io.github.thanostsiamis.horae.api.control.Permission;
import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Set;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class JdbcAuditStoreTest {

    @Test
    void auditEventsAreDurableAndTenantScoped() {
        JdbcDataSource ds = new JdbcDataSource();
        ds.setURL("jdbc:h2:mem:horae-audit-" + UUID.randomUUID() + ";DB_CLOSE_DELAY=-1");
        ds.setUser("sa");
        JdbcAuditStore store = new JdbcAuditStore(ds);
        store.initializeSchema();

        Actor actor = Actor.scoped("operator-1", Set.of("operator"), "acme");
        store.append(new AuditEvent("e1", actor, Permission.SCHEDULE_WRITE, "create", "nightly",
                "acme", Instant.now(), true));
        store.append(new AuditEvent("e2", actor, Permission.REPLAY, "replay", "dead-1",
                "other", Instant.now(), false));

        assertThat(store.list("acme", null, 10)).hasSize(1);
        assertThat(store.list("other", null, 10).get(0).allowed()).isFalse();
        assertThat(store.list(null, null, 10)).hasSize(2);
        assertThat(store.list(null, Instant.now().plusSeconds(1), 10)).isEmpty();
    }
}
