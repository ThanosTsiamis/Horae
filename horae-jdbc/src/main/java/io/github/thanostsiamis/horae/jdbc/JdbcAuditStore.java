package io.github.thanostsiamis.horae.jdbc;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.control.Actor;
import io.github.thanostsiamis.horae.api.control.AuditEvent;
import io.github.thanostsiamis.horae.api.control.AuditStore;
import io.github.thanostsiamis.horae.api.control.Permission;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;
import java.util.Objects;

/** Shared, append-only audit trail. */
public final class JdbcAuditStore implements AuditStore {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private final DataSource dataSource;

    public JdbcAuditStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    public void initializeSchema() {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS horae_audit ("
                    + "event_id VARCHAR(100) NOT NULL PRIMARY KEY, tenant VARCHAR(200) NOT NULL, "
                    + "at_epoch BIGINT NOT NULL, actor VARCHAR(200) NOT NULL, roles VARCHAR(1000) NOT NULL, "
                    + "permission VARCHAR(50) NOT NULL, action VARCHAR(100) NOT NULL, "
                    + "target VARCHAR(200), allowed BOOLEAN NOT NULL)");
        } catch (SQLException e) {
            throw HoraeException.store("audit schema initialization failed", e);
        }
    }

    @Override
    public void append(AuditEvent event) {
        String sql = "INSERT INTO horae_audit (event_id, tenant, at_epoch, actor, roles, permission, "
                + "action, target, allowed) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, event.id());
            statement.setString(2, event.tenant() == null ? "" : event.tenant());
            statement.setLong(3, event.at().toEpochMilli());
            statement.setString(4, event.actor().id());
            statement.setString(5, MAPPER.writeValueAsString(event.actor().roles()));
            statement.setString(6, event.permission().name());
            statement.setString(7, event.action());
            statement.setString(8, event.target());
            statement.setBoolean(9, event.allowed());
            statement.executeUpdate();
        } catch (Exception e) {
            throw HoraeException.store("failed to append audit event", e);
        }
    }

    @Override
    public List<AuditEvent> list(String tenant, Instant since, int limit) {
        return list(tenant, since, limit, 0);
    }

    public List<AuditEvent> list(String tenant, Instant since, int limit, long offset) {
        StringBuilder sql = new StringBuilder("SELECT event_id, tenant, at_epoch, actor, roles, "
                + "permission, action, target, allowed FROM horae_audit WHERE 1=1");
        List<Object> params = new ArrayList<>();
        if (tenant != null) {
            sql.append(" AND tenant = ?");
            params.add(tenant);
        }
        if (since != null) {
            sql.append(" AND at_epoch >= ?");
            params.add(since.toEpochMilli());
        }
        sql.append(" ORDER BY at_epoch DESC LIMIT ? OFFSET ?");
        params.add(Math.min(Math.max(1, limit), 10_000));
        params.add(Math.max(0, offset));
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql.toString())) {
            for (int i = 0; i < params.size(); i++) {
                statement.setObject(i + 1, params.get(i));
            }
            List<AuditEvent> result = new ArrayList<>();
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    @SuppressWarnings("unchecked")
                    java.util.Set<String> roles = MAPPER.readValue(rs.getString("roles"), java.util.Set.class);
                    result.add(new AuditEvent(rs.getString("event_id"),
                            new Actor(rs.getString("actor"), roles, Set.of()),
                            Permission.valueOf(rs.getString("permission")),
                            rs.getString("action"), rs.getString("target"), rs.getString("tenant"),
                            Instant.ofEpochMilli(rs.getLong("at_epoch")), rs.getBoolean("allowed")));
                }
            }
            return result;
        } catch (Exception e) {
            throw HoraeException.store("failed to query audit events", e);
        }
    }
}
