package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.ExecutionResult;
import io.github.thanostsiamis.horae.api.spi.JobStore;
import io.github.thanostsiamis.horae.api.spi.Registration;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collection;
import java.util.List;
import java.util.UUID;

/**
 * Durable, clustered job store with execution fencing and shard aggregation.
 * Completion is accepted only from the current execution id, and the lease is
 * released only after every shard of that execution has settled.
 */
public final class JdbcJobStore implements JobStore {

    private static final String TABLE = "horae_schedule";

    private final DataSource dataSource;
    private final JdbcDialect dialect;
    private final int partitions;
    private final String instanceId = UUID.randomUUID().toString();
    private volatile boolean closed;

    public JdbcJobStore(DataSource dataSource, JdbcDialect dialect) {
        this(dataSource, dialect, 16);
    }

    public JdbcJobStore(DataSource dataSource, JdbcDialect dialect, int partitions) {
        if (dataSource == null || dialect == null) {
            throw HoraeException.invalidArgument("dataSource and dialect are required");
        }
        if (partitions < 1 || partitions > 1024) {
            throw HoraeException.invalidArgument("partitions must be between 1 and 1024");
        }
        this.dataSource = dataSource;
        this.dialect = dialect;
        this.partitions = partitions;
    }

    public void initializeSchema() {
        execute(SCHEMA_SQL);
        try {
            execute(dialect.createIndexSql(TABLE, "bucket, paused, next_fire_at"));
        execute(dialect.createIndexSql(TABLE, "lease_until", "horae_lease_idx"));
        } catch (HoraeException e) {
            // MySQL has no CREATE INDEX IF NOT EXISTS; a duplicate index is fine.
            if (!(e.getCause() instanceof SQLException sql) || !isDuplicate(sql)) {
                throw e;
            }
        }
    }

    private static final String SCHEMA_SQL = """
            CREATE TABLE IF NOT EXISTS horae_schedule (
                schedule_id        VARCHAR(200) NOT NULL PRIMARY KEY,
                job_group          VARCHAR(200) NOT NULL,
                job_name           VARCHAR(200) NOT NULL,
                tenant             VARCHAR(200) NOT NULL DEFAULT '',
                bucket             INTEGER NOT NULL DEFAULT 0,
                priority           INTEGER NOT NULL DEFAULT 5,
                next_fire_at       BIGINT NOT NULL,
                paused             BOOLEAN NOT NULL DEFAULT FALSE,
                owner              VARCHAR(100),
                lease_until        BIGINT,
                execution_id       VARCHAR(100),
                completed_shards   INTEGER NOT NULL DEFAULT 0,
                failures           INTEGER NOT NULL DEFAULT 0,
                successful_runs    BIGINT NOT NULL DEFAULT 0,
                failed_runs        BIGINT NOT NULL DEFAULT 0,
                catch_up_remaining INTEGER NOT NULL DEFAULT 0,
                misfire_policy     VARCHAR(30) NOT NULL
            )
            """;

    @Override
    public String instanceId() {
        return instanceId;
    }

    @Override
    public void register(Registration registration) {
        ensureOpen();
        String insert = "INSERT INTO " + TABLE + " (schedule_id, job_group, job_name, tenant, bucket, next_fire_at, "
                + "paused, owner, lease_until, execution_id, completed_shards, failures, "
                + "successful_runs, failed_runs, catch_up_remaining, misfire_policy, priority) "
                + "VALUES (?, ?, ?, ?, ?, ?, FALSE, NULL, NULL, NULL, 0, 0, 0, 0, 0, ?, ?)";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(insert)) {
            statement.setString(1, registration.schedule().id().value());
            statement.setString(2, registration.job().id().group());
            statement.setString(3, registration.job().id().name());
            statement.setString(4, registration.job().id().tenant());
            statement.setInt(5, Math.floorMod(registration.schedule().id().value().hashCode(), partitions));
            statement.setLong(6, registration.firstFireAt().toEpochMilli());
            statement.setString(7, registration.misfirePolicy().name());
            statement.setInt(8, registration.job().priority());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("failed to register schedule " + registration.schedule().id(), e);
        }
    }

    @Override
    public boolean registerIfAbsent(Registration registration) {
        ensureOpen();
        String select = "SELECT 1 FROM " + TABLE + " WHERE schedule_id = ?";
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(select)) {
            statement.setString(1, registration.schedule().id().value());
            try (ResultSet rs = statement.executeQuery()) {
                if (rs.next()) {
                    return false;
                }
            }
        } catch (SQLException e) {
            throw HoraeException.store("failed to look up schedule " + registration.schedule().id(), e);
        }
        try {
            register(registration);
            return true;
        } catch (HoraeException e) {
            // Only a duplicate-key violation means another node won the race.
            if (!(e.getCause() instanceof SQLException sql) || !isDuplicate(sql)) {
                throw e;
            }
            return false;
        }
    }

    private static boolean isDuplicate(SQLException e) {
        String state = e.getSQLState();
        return state != null && state.startsWith("23");
    }

    @Override
    public void unregister(ScheduleId id) {
        executeUpdate("DELETE FROM " + TABLE + " WHERE schedule_id = ?",
                statement -> statement.setString(1, id.value()));
    }

    @Override
    public List<Claim> claimDue(Instant now, Duration leaseDuration, int limit) {
        return claim("paused = FALSE AND next_fire_at <= ? AND (owner IS NULL OR lease_until < ?)",
                2, now, leaseDuration, limit);
    }

    @Override
    public List<Claim> claimDue(Instant now, Duration leaseDuration, int limit, int partition) {
        return claim("bucket = ? AND paused = FALSE AND next_fire_at <= ? "
                + "AND (owner IS NULL OR lease_until < ?)", 2, now, leaseDuration, limit, partition);
    }

    @Override
    public List<Claim> recoverExpired(Instant now, Duration leaseDuration, int limit) {
        return claim("paused = FALSE AND owner IS NOT NULL AND lease_until < ?", 1, now, leaseDuration, limit);
    }

    private List<Claim> claim(String predicate, int predicateParams, Instant now,
                              Duration leaseDuration, int limit) {
        return claim(predicate, predicateParams, now, leaseDuration, limit, null);
    }

    private List<Claim> claim(String predicate, int predicateParams, Instant now,
                              Duration leaseDuration, int limit, Integer partitionedBucket) {
        ensureOpen();
        String select = "SELECT schedule_id, job_group, job_name, tenant, next_fire_at, failures, "
                + "catch_up_remaining, priority FROM " + TABLE + " WHERE " + predicate
                + " ORDER BY priority DESC, next_fire_at ASC LIMIT ?" + dialect.claimLockSuffix();
        String update = "UPDATE " + TABLE + " SET owner = ?, lease_until = ?, execution_id = ?, "
                + "completed_shards = 0, failures = ? "
                + "WHERE schedule_id = ? AND (owner IS NULL OR lease_until < ?)";
        List<Claim> claims = new ArrayList<>();
        Connection connection = null;
        try {
            connection = dataSource.getConnection();
            connection.setAutoCommit(false);
            try (PreparedStatement statement = connection.prepareStatement(select)) {
                int index = 1;
                if (partitionedBucket != null) {
                    statement.setInt(index++, Math.floorMod(partitionedBucket, partitions));
                }
                statement.setLong(index++, now.toEpochMilli());
                if (predicateParams == 2) {
                    statement.setLong(index++, now.toEpochMilli());
                    statement.setInt(index, limit);
                } else {
                    statement.setInt(index, limit);
                }
                try (ResultSet rs = statement.executeQuery()) {
                    while (rs.next()) {
                        claims.add(readClaim(rs));
                    }
                }
            }
            long leaseUntil = now.plus(leaseDuration).toEpochMilli();
            List<Claim> owned = new ArrayList<>();
            try (PreparedStatement statement = connection.prepareStatement(update)) {
                for (Claim claim : claims) {
                    statement.setString(1, instanceId);
                    statement.setLong(2, leaseUntil);
                    statement.setString(3, claim.executionId().toString());
                    statement.setInt(4, claim.attempt());
                    statement.setString(5, claim.scheduleId().value());
                    statement.setLong(6, now.toEpochMilli());
                    if (statement.executeUpdate() == 1) {
                        owned.add(new Claim(claim.scheduleId(), claim.jobId(), claim.executionId(),
                                claim.scheduledAt(), instanceId, Instant.ofEpochMilli(leaseUntil),
                                claim.attempt(), claim.shardIndex(), claim.shardTotal(),
                                claim.catchUpRemaining()));
                    }
                }
            }
            connection.commit();
            return owned;
        } catch (SQLException e) {
            rollbackQuietly(connection);
            throw HoraeException.store("failed to claim due schedules", e);
        } finally {
            resetAutoCommitQuietly(connection);
            closeQuietly(connection);
        }
    }

    private static Claim readClaim(ResultSet rs) throws SQLException {
        String scheduleId = rs.getString("schedule_id");
        String group = rs.getString("job_group");
        String name = rs.getString("job_name");
        String tenant = rs.getString("tenant");
        int failures = rs.getInt("failures");
        int catchUp = rs.getInt("catch_up_remaining");
        return new Claim(new ScheduleId(scheduleId), new JobId(group, name, tenant),
                UUID.randomUUID(), Instant.ofEpochMilli(rs.getLong("next_fire_at")),
                null, null, failures + 1, 0, 1, catchUp);
    }

    @Override
    public void complete(Claim claim, ExecutionResult result, Instant nextFireAt) {
        String sql = "UPDATE " + TABLE + " SET "
                + "successful_runs = successful_runs + ?, failed_runs = failed_runs + ?, "
                + "next_fire_at = CASE WHEN completed_shards + 1 >= ? THEN ? ELSE next_fire_at END, "
                + "owner = CASE WHEN completed_shards + 1 >= ? THEN NULL ELSE owner END, "
                + "lease_until = CASE WHEN completed_shards + 1 >= ? THEN NULL ELSE lease_until END, "
                + "execution_id = CASE WHEN completed_shards + 1 >= ? THEN NULL ELSE execution_id END, "
                + "completed_shards = CASE WHEN completed_shards + 1 >= ? THEN 0 ELSE completed_shards + 1 END, "
                + "failures = CASE WHEN completed_shards + 1 >= ? THEN ? ELSE failures END, "
                + "catch_up_remaining = CASE WHEN completed_shards + 1 >= ? THEN ? ELSE catch_up_remaining END "
                + "WHERE schedule_id = ? AND execution_id = ?";
        int finalFailures = result.succeeded() ? 0
                : (result.wasSkipped() ? Math.max(0, claim.attempt() - 1) : claim.attempt());
        executeUpdate(sql, statement -> {
            statement.setLong(1, result.succeeded() ? 1 : 0);
            statement.setLong(2, !result.succeeded() && !result.wasSkipped() ? 1 : 0);
            int shards = Math.max(1, claim.shardTotal());
            statement.setInt(3, shards);
            statement.setLong(4, nextFireAt.toEpochMilli());
            statement.setInt(5, shards);
            statement.setInt(6, shards);
            statement.setInt(7, shards);
            statement.setInt(8, shards);
            statement.setInt(9, shards);
            statement.setInt(10, finalFailures);
            statement.setInt(11, shards);
            statement.setInt(12, claim.catchUpRemaining());
            statement.setString(13, claim.scheduleId().value());
            statement.setString(14, claim.executionId().toString());
        });
    }

    @Override
    public void skipAll(Claim claim, Instant nextFireAt) {
        String sql = "UPDATE " + TABLE + " SET next_fire_at = ?, owner = NULL, lease_until = NULL, "
                + "execution_id = NULL, completed_shards = 0, catch_up_remaining = 0, "
                + "failures = CASE WHEN failures > 0 THEN failures - 1 ELSE 0 END "
                + "WHERE schedule_id = ? AND execution_id = ?";
        executeUpdate(sql, statement -> {
            statement.setLong(1, nextFireAt.toEpochMilli());
            statement.setString(2, claim.scheduleId().value());
            statement.setString(3, claim.executionId().toString());
        });
    }

    @Override
    public void release(Claim claim) {
        String sql = "UPDATE " + TABLE + " SET owner = NULL, lease_until = NULL, "
                + "execution_id = NULL, completed_shards = 0, "
                + "failures = CASE WHEN failures > 0 THEN failures - 1 ELSE 0 END "
                + "WHERE schedule_id = ? AND execution_id = ?";
        executeUpdate(sql, statement -> {
            statement.setString(1, claim.scheduleId().value());
            statement.setString(2, claim.executionId().toString());
        });
    }

    @Override
    public void heartbeat(Collection<Claim> claims, Instant leaseUntil) {
        if (claims.isEmpty()) {
            return;
        }
        String sql = "UPDATE " + TABLE + " SET lease_until = ? "
                + "WHERE schedule_id = ? AND owner = ? AND execution_id = ?";
        Connection connection = null;
        try {
            connection = dataSource.getConnection();
            connection.setAutoCommit(false);
            try (PreparedStatement statement = connection.prepareStatement(sql)) {
                for (Claim claim : claims) {
                    statement.setLong(1, leaseUntil.toEpochMilli());
                    statement.setString(2, claim.scheduleId().value());
                    statement.setString(3, claim.owner() == null ? instanceId : claim.owner());
                    statement.setString(4, claim.executionId().toString());
                    statement.addBatch();
                }
                statement.executeBatch();
            }
            connection.commit();
        } catch (SQLException e) {
            rollbackQuietly(connection);
            throw HoraeException.store("failed to renew leases", e);
        } finally {
            resetAutoCommitQuietly(connection);
            closeQuietly(connection);
        }
    }

    @Override
    public long count() {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT COUNT(*) FROM " + TABLE);
             ResultSet rs = statement.executeQuery()) {
            return rs.next() ? rs.getLong(1) : 0;
        } catch (SQLException e) {
            throw HoraeException.store("failed to count schedules", e);
        }
    }

    @Override
    public List<ScheduleSnapshot> list(int limit) {
        return list(limit, 0);
    }

    @Override
    public List<ScheduleSnapshot> list(int limit, long offset) {
        return executeQuery("SELECT schedule_id, job_group, job_name, tenant, next_fire_at, paused, owner, "
                + "failures, successful_runs, failed_runs FROM " + TABLE + " LIMIT ? OFFSET ?",
                statement -> {
                    statement.setInt(1, Math.max(0, limit));
                    statement.setLong(2, Math.max(0, offset));
                });
    }

    @Override
    public ScheduleSnapshot state(ScheduleId id) {
        List<ScheduleSnapshot> found = executeQuery(
                "SELECT schedule_id, job_group, job_name, tenant, next_fire_at, paused, owner, failures, "
                        + "successful_runs, failed_runs FROM " + TABLE + " WHERE schedule_id = ?",
                statement -> statement.setString(1, id.value()));
        if (found.isEmpty()) {
            throw HoraeException.notFound("unknown schedule: " + id);
        }
        return found.get(0);
    }

    @Override
    public List<ScheduleSnapshot> list() {
        return executeQuery("SELECT schedule_id, job_group, job_name, tenant, next_fire_at, paused, owner, "
                + "failures, successful_runs, failed_runs FROM " + TABLE, statement -> {});
    }

    private List<ScheduleSnapshot> executeQuery(String sql, StatementBinder binder) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            List<ScheduleSnapshot> result = new ArrayList<>();
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    result.add(new ScheduleSnapshot(
                            new ScheduleId(rs.getString("schedule_id")),
                            new JobId(rs.getString("job_group"), rs.getString("job_name"), rs.getString("tenant")),
                            rs.getString("tenant"),
                            Instant.ofEpochMilli(rs.getLong("next_fire_at")),
                            rs.getBoolean("paused"),
                            rs.getString("owner"),
                            rs.getInt("failures"),
                            rs.getLong("successful_runs"),
                            rs.getLong("failed_runs")));
                }
            }
            return result;
        } catch (SQLException e) {
            throw HoraeException.store("schedule query failed", e);
        }
    }

    @Override
    public void pause(ScheduleId id) {
        setPaused(id, true);
    }

    @Override
    public void resume(ScheduleId id) {
        setPaused(id, false);
    }

    private void setPaused(ScheduleId id, boolean paused) {
        executeUpdate("UPDATE " + TABLE + " SET paused = ? WHERE schedule_id = ?", statement -> {
            statement.setBoolean(1, paused);
            statement.setString(2, id.value());
        });
    }

    @Override
    public void triggerNow(ScheduleId id, Instant now) {
        // Keep the current lease: a live owner must not be duplicated by a manual trigger.
        executeUpdate("UPDATE " + TABLE + " SET next_fire_at = ? WHERE schedule_id = ?", statement -> {
            statement.setLong(1, now.toEpochMilli());
            statement.setString(2, id.value());
        });
    }

    @Override
    public void resetFailures(ScheduleId id, Instant nextFireAt) {
        executeUpdate("UPDATE " + TABLE + " SET next_fire_at = ?, failures = 0, owner = NULL, "
                + "lease_until = NULL, execution_id = NULL, completed_shards = 0, catch_up_remaining = 0 "
                + "WHERE schedule_id = ?", statement -> {
            statement.setLong(1, nextFireAt.toEpochMilli());
            statement.setString(2, id.value());
        });
    }

    @Override
    public void releaseOwner(String owner) {
        executeUpdate("UPDATE " + TABLE + " SET owner = NULL, lease_until = NULL, "
                + "execution_id = NULL, completed_shards = 0 WHERE owner = ?",
                statement -> statement.setString(1, owner));
    }

    @FunctionalInterface
    private interface StatementBinder {
        void bind(PreparedStatement statement) throws SQLException;
    }

    private void executeUpdate(String sql, StatementBinder binder) {
        ensureOpen();
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(sql)) {
            binder.bind(statement);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("jdbc update failed", e);
        }
    }

    private void execute(String sql) {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        } catch (SQLException e) {
            throw HoraeException.store("schema initialization failed", e);
        }
    }

    private static void closeQuietly(Connection connection) {
        if (connection != null) {
            try {
                connection.close();
            } catch (SQLException ignored) {
                // nothing useful to do while unwinding
            }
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

    private void ensureOpen() {
        if (closed) {
            throw HoraeException.scheduling("job store is closed", null);
        }
    }

    @Override
    public void close() {
        closed = true;
    }
}
