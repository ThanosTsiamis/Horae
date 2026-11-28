package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.spi.QuotaDecision;
import io.github.thanostsiamis.horae.api.spi.QuotaStore;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Fleet-wide quota counter backed by one small table. */
public final class JdbcQuotaStore implements QuotaStore {

    private final DataSource dataSource;

    public JdbcQuotaStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    public void initializeSchema() {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS horae_quota ("
                    + "tenant VARCHAR(200) NOT NULL, window_start BIGINT NOT NULL, used INTEGER NOT NULL, "
                    + "PRIMARY KEY (tenant, window_start))");
        } catch (SQLException e) {
            throw HoraeException.store("quota schema initialization failed", e);
        }
    }

    @Override
    public QuotaDecision tryAcquire(String tenant, Instant windowStart, Duration window, int limit) {
        if (limit <= 0) {
            return QuotaDecision.allowed(windowStart.plus(window));
        }
        long windowMillis = windowStart.toEpochMilli();
        String increment = "UPDATE horae_quota SET used = used + 1 "
                + "WHERE tenant = ? AND window_start = ? AND used < ?";
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                if (increment(connection, increment, tenant, windowMillis, limit)) {
                    connection.commit();
                    return QuotaDecision.allowed(windowStart.plus(window));
                }
                try {
                    insertWindow(connection, tenant, windowMillis);
                    connection.commit();
                    return QuotaDecision.allowed(windowStart.plus(window));
                } catch (SQLException duplicate) {
                    // Another pod created the window between our UPDATE and INSERT.
                    if (duplicate.getSQLState() == null || !duplicate.getSQLState().startsWith("23")) {
                        throw duplicate;
                    }
                    boolean acquired = increment(connection, increment, tenant, windowMillis, limit);
                    connection.commit();
                    return acquired ? QuotaDecision.allowed(windowStart.plus(window))
                            : QuotaDecision.denied(windowStart.plus(window));
                }
            } catch (SQLException e) {
                connection.rollback();
                throw HoraeException.store("quota check failed", e);
            } finally {
                try {
                    connection.setAutoCommit(true);
                } catch (SQLException ignored) {
                    // connection may already be closed by the pool
                }
            }
        } catch (SQLException e) {
            throw HoraeException.store("quota connection failed", e);
        }
    }

    private static boolean increment(Connection connection, String sql,
                                     String tenant, long windowStart, int limit) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, tenant);
            statement.setLong(2, windowStart);
            statement.setInt(3, limit);
            return statement.executeUpdate() == 1;
        }
    }

    private static void insertWindow(Connection connection, String tenant, long windowStart) throws SQLException {
        try (PreparedStatement statement = connection.prepareStatement(
                "INSERT INTO horae_quota (tenant, window_start, used) VALUES (?, ?, 1)")) {
            statement.setString(1, tenant);
            statement.setLong(2, windowStart);
            statement.executeUpdate();
        }
    }

    public int used(String tenant, Instant windowStart) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT used FROM horae_quota WHERE tenant = ? AND window_start = ?")) {
            statement.setString(1, tenant);
            statement.setLong(2, windowStart.toEpochMilli());
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() ? rs.getInt("used") : 0;
            }
        } catch (SQLException e) {
            throw HoraeException.store("failed to read quota usage", e);
        }
    }
}
