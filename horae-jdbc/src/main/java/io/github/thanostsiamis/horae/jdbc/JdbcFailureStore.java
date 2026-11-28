package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.failure.AttemptRecord;
import io.github.thanostsiamis.horae.api.failure.DeadLetterEntry;
import io.github.thanostsiamis.horae.api.failure.FailureStore;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/** JDBC-backed attempt history and dead-letter store. */
public final class JdbcFailureStore implements FailureStore {

    private final DataSource dataSource;

    public JdbcFailureStore(DataSource dataSource) {
        if (dataSource == null) {
            throw HoraeException.invalidArgument("dataSource is required");
        }
        this.dataSource = dataSource;
    }

    public void initializeSchema() {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS horae_attempt_history (
                        execution_id VARCHAR(100) NOT NULL,
                        schedule_id VARCHAR(200) NOT NULL,
                        job_group VARCHAR(200) NOT NULL,
                        job_name VARCHAR(200) NOT NULL,
                        tenant VARCHAR(200) NOT NULL DEFAULT '',
                        idempotency_key VARCHAR(500),
                        attempt INTEGER NOT NULL,
                        started_at BIGINT NOT NULL,
                        ended_at BIGINT NOT NULL,
                        succeeded BOOLEAN NOT NULL,
                        error VARCHAR(2000),
                        trace_id VARCHAR(64),
                        PRIMARY KEY (execution_id, attempt)
                    )
                    """);
            statement.execute("""
                    CREATE TABLE IF NOT EXISTS horae_dead_letter (
                        dead_id VARCHAR(100) NOT NULL PRIMARY KEY,
                        schedule_id VARCHAR(200) NOT NULL,
                        job_group VARCHAR(200) NOT NULL,
                        job_name VARCHAR(200) NOT NULL,
                        tenant VARCHAR(200) NOT NULL DEFAULT '',
                        idempotency_key VARCHAR(500),
                        error VARCHAR(2000),
                        attempts INTEGER NOT NULL,
                        exhausted_condition VARCHAR(30) NOT NULL,
                        dead_lettered_at BIGINT NOT NULL,
                        expires_at BIGINT,
                        trace_id VARCHAR(64)
                    )
                    """);
        } catch (SQLException e) {
            throw HoraeException.store("failure-store schema initialization failed", e);
        }
    }

    @Override
    public void record(AttemptRecord attempt) {
        String sql = "INSERT INTO horae_attempt_history (execution_id, schedule_id, job_group, job_name, "
                + "tenant, idempotency_key, attempt, started_at, ended_at, succeeded, error, trace_id) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, attempt.executionId());
            statement.setString(2, attempt.scheduleId().value());
            statement.setString(3, attempt.jobId().group());
            statement.setString(4, attempt.jobId().name());
            statement.setString(5, attempt.jobId().tenant());
            statement.setString(6, attempt.idempotencyKey());
            statement.setInt(7, attempt.attempt());
            statement.setLong(8, attempt.startedAt().toEpochMilli());
            statement.setLong(9, attempt.endedAt().toEpochMilli());
            statement.setBoolean(10, attempt.succeeded());
            statement.setString(11, truncate(attempt.error()));
            statement.setString(12, attempt.traceId());
            statement.executeUpdate();
        } catch (SQLException e) {
            // Shards of one execution share executionId+attempt; duplicates are expected.
            String state = e.getSQLState();
            if (state == null || !state.startsWith("23")) {
                throw HoraeException.store("failed to record attempt", e);
            }
        }
    }

    @Override
    public void deadLetter(DeadLetterEntry entry) {
        String sql = "INSERT INTO horae_dead_letter (dead_id, schedule_id, job_group, job_name, tenant, "
                + "idempotency_key, error, attempts, exhausted_condition, dead_lettered_at, expires_at, trace_id) "
                + "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            statement.setString(1, entry.deadId());
            statement.setString(2, entry.scheduleId().value());
            statement.setString(3, entry.jobId().group());
            statement.setString(4, entry.jobId().name());
            statement.setString(5, entry.jobId().tenant());
            statement.setString(6, entry.idempotencyKey());
            statement.setString(7, truncate(entry.error()));
            statement.setInt(8, entry.attempts());
            statement.setString(9, entry.exhaustedCondition());
            statement.setLong(10, entry.deadLetteredAt().toEpochMilli());
            if (entry.expiresAt() == null) {
                statement.setNull(11, java.sql.Types.BIGINT);
            } else {
                statement.setLong(11, entry.expiresAt().toEpochMilli());
            }
            statement.setString(12, entry.traceId());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("failed to dead-letter execution", e);
        }
    }

    @Override
    public long deadCount() {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT COUNT(*) FROM horae_dead_letter");
             ResultSet rs = statement.executeQuery()) {
            return rs.next() ? rs.getLong(1) : 0;
        } catch (SQLException e) {
            throw HoraeException.store("failed to count dead letters", e);
        }
    }

    @Override
    public List<DeadLetterEntry> listDead(int limit) {
        return listDead(limit, 0);
    }

    @Override
    public List<DeadLetterEntry> listDead(int limit, long offset) {
        return query(" LIMIT ? OFFSET ?", statement -> {
            statement.setInt(1, Math.max(0, limit));
            statement.setLong(2, Math.max(0, offset));
        });
    }

    @Override
    public Optional<DeadLetterEntry> findDead(String deadId) {
        return query(" WHERE dead_id = ?", statement -> statement.setString(1, deadId)).stream().findFirst();
    }

    @Override
    public List<DeadLetterEntry> listDead() {
        return query("", statement -> {});
    }

    private List<DeadLetterEntry> query(String suffix, SqlBinder binder) {
        String sql = "SELECT dead_id, schedule_id, job_group, job_name, tenant, idempotency_key, error, "
                + "attempts, exhausted_condition, dead_lettered_at, expires_at, trace_id "
                + "FROM horae_dead_letter" + suffix;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            List<DeadLetterEntry> result = new ArrayList<>();
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    long expires = rs.getLong("expires_at");
                    boolean expiresNull = rs.wasNull();
                    result.add(new DeadLetterEntry(
                            rs.getString("dead_id"),
                            new JobId(rs.getString("job_group"), rs.getString("job_name"), rs.getString("tenant")),
                            new ScheduleId(rs.getString("schedule_id")),
                            rs.getString("idempotency_key"),
                            rs.getString("error"),
                            rs.getInt("attempts"),
                            rs.getString("exhausted_condition"),
                            Instant.ofEpochMilli(rs.getLong("dead_lettered_at")),
                            expiresNull ? null : Instant.ofEpochMilli(expires),
                            rs.getString("trace_id")));
                }
            }
            return result;
        } catch (SQLException e) {
            throw HoraeException.store("failed to query dead letters", e);
        }
    }

    @Override
    public void removeDead(String deadId) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "DELETE FROM horae_dead_letter WHERE dead_id = ?")) {
            statement.setString(1, deadId);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("failed to remove dead letter", e);
        }
    }

    @Override
    public int purgeHistoryBefore(java.time.Instant cutoff, int batchLimit) {
        String select = "SELECT execution_id, attempt FROM horae_attempt_history "
                + "WHERE ended_at < ? LIMIT ?";
        String delete = "DELETE FROM horae_attempt_history WHERE execution_id = ? AND attempt = ?";
        int removed = 0;
        try (Connection connection = dataSource.getConnection();
             PreparedStatement query = connection.prepareStatement(select);
             PreparedStatement statement = connection.prepareStatement(delete)) {
            query.setLong(1, cutoff.toEpochMilli());
            query.setInt(2, batchLimit);
            try (ResultSet rs = query.executeQuery()) {
                while (rs.next()) {
                    statement.setString(1, rs.getString("execution_id"));
                    statement.setInt(2, rs.getInt("attempt"));
                    removed += statement.executeUpdate();
                }
            }
        } catch (SQLException e) {
            throw HoraeException.store("failed to purge attempt history", e);
        }
        return removed;
    }

    @Override
    public void resetHistory(ScheduleId scheduleId) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "DELETE FROM horae_attempt_history WHERE schedule_id = ?")) {
            statement.setString(1, scheduleId.value());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("failed to reset attempt history", e);
        }
    }

    private static String truncate(String value) {
        if (value == null) {
            return null;
        }
        return value.length() > 2000 ? value.substring(0, 2000) : value;
    }

    @FunctionalInterface
    private interface SqlBinder {
        void bind(PreparedStatement statement) throws SQLException;
    }
}
