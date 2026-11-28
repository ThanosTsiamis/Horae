package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.OutboxRecord;
import io.github.thanostsiamis.horae.api.spi.OutboxStore;
import io.github.thanostsiamis.horae.ops.json.Json;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Durable outbox backed by a single JDBC table.
 *
 * <p>{@link #append(Connection, OutboxRecord)} participates in the caller's
 * transaction: insert the business row and its outbox event through the same
 * {@code Connection}, then commit once. The plain {@link #append(OutboxRecord)}
 * uses its own connection for callers that do not manage transactions.</p>
 *
 * <p>{@link #claim} uses a select followed by an atomic conditional update
 * ({@code WHERE published_at IS NULL AND (lease_owner IS NULL OR lease_until < now)}).
 * Concurrent nodes serialize on that update and only one of them sees an affected
 * row, so no database-specific {@code SKIP LOCKED} syntax is required.</p>
 */
public final class JdbcOutboxStore implements LeasedOutboxStore {

    private static final String TABLE = "horae_outbox";

    private static final String SCHEMA_SQL = """
            CREATE TABLE IF NOT EXISTS horae_outbox (
                id           VARCHAR(200) NOT NULL PRIMARY KEY,
                topic        VARCHAR(500) NOT NULL,
                headers      CLOB NOT NULL,
                payload      CLOB,
                created_at   BIGINT NOT NULL,
                published_at BIGINT,
                lease_owner  VARCHAR(100),
                lease_until  BIGINT
            )
            """;

    private static final String COLUMNS = "id, topic, headers, payload, created_at, published_at";
    private static final String PENDING_PREDICATE =
            "published_at IS NULL AND (lease_owner IS NULL OR lease_until < ?)";

    private final DataSource dataSource;
    private final java.time.Clock clock;

    public JdbcOutboxStore(DataSource dataSource) {
        this(dataSource, java.time.Clock.systemUTC());
    }

    public JdbcOutboxStore(DataSource dataSource, java.time.Clock clock) {
        this.dataSource = dataSource;
        this.clock = java.util.Objects.requireNonNull(clock, "clock");
    }

    public void initializeSchema() {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(SCHEMA_SQL);
        } catch (SQLException e) {
            throw HoraeException.store("outbox schema initialization failed", e);
        }
    }

    @Override
    public void append(OutboxRecord record) {
        Objects.requireNonNull(record, "record");
        try (Connection connection = dataSource.getConnection()) {
            append(connection, record);
        } catch (SQLException e) {
            throw HoraeException.store("failed to open a connection for outbox append", e);
        }
    }

    /**
     * Insert using the caller's connection and transaction. This method never
     * commits or rolls back; the caller decides the transaction boundary.
     */
    public void append(Connection connection, OutboxRecord record) {
        Objects.requireNonNull(connection, "connection");
        Objects.requireNonNull(record, "record");
        String sql = "INSERT INTO " + TABLE
                + " (id, topic, headers, payload, created_at, published_at, lease_owner, lease_until)"
                + " VALUES (?, ?, ?, ?, ?, NULL, NULL, NULL)";
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, record.id());
            statement.setString(2, record.topic());
            statement.setString(3, Json.write(record.headers()));
            statement.setString(4, record.payload());
            statement.setLong(5, record.createdAt().toEpochMilli());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("failed to append outbox record " + record.id(), e);
        }
    }

    @Override
    public List<OutboxRecord> pending(int limit) {
        checkLimit(limit);
        String sql = "SELECT " + COLUMNS + " FROM " + TABLE + " WHERE " + PENDING_PREDICATE
                + " ORDER BY created_at ASC, id ASC LIMIT ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setLong(1, clock.instant().toEpochMilli());
            statement.setInt(2, limit);
            return readAll(statement);
        } catch (SQLException e) {
            throw HoraeException.store("failed to read pending outbox records", e);
        }
    }

    @Override
    public void markPublished(String id, Instant publishedAt) {
        Objects.requireNonNull(id, "id");
        executeUpdate("UPDATE " + TABLE
                        + " SET published_at = ?, lease_owner = NULL, lease_until = NULL"
                        + " WHERE id = ? AND published_at IS NULL",
                statement -> {
                    statement.setLong(1, (publishedAt == null ? clock.instant() : publishedAt).toEpochMilli());
                    statement.setString(2, id);
                });
    }

    @Override
    public List<OutboxRecord> claim(int limit, String nodeId, Duration leaseDuration, Instant now) {
        checkLimit(limit);
        Objects.requireNonNull(nodeId, "nodeId");
        Objects.requireNonNull(leaseDuration, "leaseDuration");
        Objects.requireNonNull(now, "now");
        if (leaseDuration.isNegative()) {
            throw HoraeException.invalidArgument("leaseDuration must not be negative");
        }
        String select = "SELECT " + COLUMNS + " FROM " + TABLE + " WHERE " + PENDING_PREDICATE
                + " ORDER BY created_at ASC, id ASC LIMIT ?";
        String update = "UPDATE " + TABLE + " SET lease_owner = ?, lease_until = ? WHERE id = ? AND "
                + PENDING_PREDICATE;
        Connection connection = null;
        try {
            connection = dataSource.getConnection();
            connection.setAutoCommit(false);
            Map<String, OutboxRecord> candidates = new LinkedHashMap<>();
            try (PreparedStatement statement = connection.prepareStatement(select)) {
                statement.setLong(1, now.toEpochMilli());
                statement.setInt(2, limit);
                try (ResultSet rs = statement.executeQuery()) {
                    while (rs.next()) {
                        OutboxRecord record = readRecord(rs);
                        candidates.put(record.id(), record);
                    }
                }
            }
            long leaseUntil = now.plus(leaseDuration).toEpochMilli();
            List<OutboxRecord> claimed = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(update)) {
                for (OutboxRecord candidate : candidates.values()) {
                    statement.setString(1, nodeId);
                    statement.setLong(2, leaseUntil);
                    statement.setString(3, candidate.id());
                    statement.setLong(4, now.toEpochMilli());
                    if (statement.executeUpdate() == 1) {
                        claimed.add(candidate);
                    }
                }
            }
            connection.commit();
            return List.copyOf(claimed);
        } catch (SQLException e) {
            rollbackQuietly(connection);
            throw HoraeException.store("failed to claim outbox records", e);
        } finally {
            resetAutoCommitQuietly(connection);
        }
    }

    @Override
    public boolean markPublished(String id, String nodeId, Instant publishedAt) {
        Objects.requireNonNull(id, "id");
        Objects.requireNonNull(nodeId, "nodeId");
        String sql = "UPDATE " + TABLE + " SET published_at = ?, lease_owner = NULL, lease_until = NULL"
                + " WHERE id = ? AND published_at IS NULL AND lease_owner = ? AND lease_until >= ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            Instant at = publishedAt == null ? clock.instant() : publishedAt;
            statement.setLong(1, at.toEpochMilli());
            statement.setString(2, id);
            statement.setString(3, nodeId);
            statement.setLong(4, clock.instant().toEpochMilli());
            return statement.executeUpdate() == 1;
        } catch (SQLException e) {
            throw HoraeException.store("failed to mark outbox record published: " + id, e);
        }
    }

    public Optional<OutboxRecord> find(String id) {
        String sql = "SELECT " + COLUMNS + " FROM " + TABLE + " WHERE id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, id);
            List<OutboxRecord> found = readAll(statement);
            return found.isEmpty() ? Optional.empty() : Optional.of(found.get(0));
        } catch (SQLException e) {
            throw HoraeException.store("failed to read outbox record: " + id, e);
        }
    }

    public int size() {
        return count("SELECT COUNT(*) FROM " + TABLE);
    }

    public int publishedCount() {
        return count("SELECT COUNT(*) FROM " + TABLE + " WHERE published_at IS NOT NULL");
    }

    private int count(String sql) {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement();
             ResultSet rs = statement.executeQuery(sql)) {
            return rs.next() ? rs.getInt(1) : 0;
        } catch (SQLException e) {
            throw HoraeException.store("outbox count failed", e);
        }
    }

    private static List<OutboxRecord> readAll(PreparedStatement statement) throws SQLException {
        List<OutboxRecord> result = new ArrayList<>();
        try (ResultSet rs = statement.executeQuery()) {
            while (rs.next()) {
                result.add(readRecord(rs));
            }
        }
        return result;
    }

    private static OutboxRecord readRecord(ResultSet rs) throws SQLException {
        String headersJson = rs.getString("headers");
        long publishedAt = rs.getLong("published_at");
        boolean wasNull;
        if (publishedAt == 0) {
            wasNull = rs.wasNull();
        } else {
            wasNull = false;
        }
        Instant published = wasNull ? null : Instant.ofEpochMilli(publishedAt);
        return new OutboxRecord(
                rs.getString("id"),
                rs.getString("topic"),
                readHeaders(headersJson),
                rs.getString("payload"),
                Instant.ofEpochMilli(rs.getLong("created_at")),
                published);
    }

    private static Map<String, String> readHeaders(String json) {
        if (json == null || json.isBlank()) {
            return Map.of();
        }
        Object parsed = Json.parse(json);
        if (!(parsed instanceof Map<?, ?> map)) {
            return Map.of();
        }
        Map<String, String> result = new LinkedHashMap<>();
        map.forEach((key, value) -> result.put(String.valueOf(key), value == null ? "" : String.valueOf(value)));
        return result;
    }

    private void executeUpdate(String sql, StatementBinder binder) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("outbox update failed", e);
        }
    }

    @FunctionalInterface
    private interface StatementBinder {
        void bind(PreparedStatement statement) throws SQLException;
    }

    private static void checkLimit(int limit) {
        if (limit < 1) {
            throw HoraeException.invalidArgument("limit must be at least 1");
        }
    }

    private static void rollbackQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.rollback();
            } catch (SQLException ignored) {
                // preserve the original failure
            }
        }
    }

    private static void resetAutoCommitQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.setAutoCommit(true);
            } catch (SQLException ignored) {
                // pooled connections may already be closed
            }
        }
    }
}
