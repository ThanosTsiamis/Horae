package io.github.thanostsiamis.horae.jdbc;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.spi.Claim;
import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * The atomic claim protocol: SELECT ... FOR UPDATE SKIP LOCKED followed by a
 * guarded UPDATE that stamps owner, lease and a fresh execution id.
 */
final class JdbcClaimOperations {
    private static final String TABLE = "horae_schedule";

    private final DataSource dataSource;
    private final JdbcDialect dialect;
    private final int partitions;
    private final String instanceId;

    JdbcClaimOperations(DataSource dataSource, JdbcDialect dialect, int partitions, String instanceId) {
        this.dataSource = dataSource;
        this.dialect = dialect;
        this.partitions = partitions;
        this.instanceId = instanceId;
    }

    public List<Claim> claimDue(Instant now, Duration leaseDuration, int limit) {
        return claim("paused = FALSE AND next_fire_at <= ? AND (owner IS NULL OR lease_until < ?)",
                2, now, leaseDuration, limit);
    }

    public List<Claim> claimDue(Instant now, Duration leaseDuration, int limit, int partition) {
        return claim("bucket = ? AND paused = FALSE AND next_fire_at <= ? "
                + "AND (owner IS NULL OR lease_until < ?)", 2, now, leaseDuration, limit, partition);
    }

    public List<Claim> recoverExpired(Instant now, Duration leaseDuration, int limit) {
        return claim("paused = FALSE AND owner IS NOT NULL AND lease_until < ?", 1, now, leaseDuration, limit);
    }

    private List<Claim> claim(String predicate, int predicateParams, Instant now,
                              Duration leaseDuration, int limit) {
        return claim(predicate, predicateParams, now, leaseDuration, limit, null);
    }

    private List<Claim> claim(String predicate, int predicateParams, Instant now,
                              Duration leaseDuration, int limit, Integer partitionedBucket) {
        String select = "SELECT schedule_id, job_group, job_name, tenant, next_fire_at, failures, "
                + "catch_up_remaining, priority, fire_id FROM " + TABLE + " WHERE " + predicate
                + " ORDER BY priority DESC, next_fire_at ASC LIMIT ?" + dialect.claimLockSuffix();
        String update = "UPDATE " + TABLE + " SET owner = ?, lease_until = ?, execution_id = ?, "
                + "fire_id = COALESCE(fire_id, ?), completed_shards = 0, failures = ? "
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
                    statement.setString(4, claim.fireId().toString());
                    statement.setInt(5, claim.attempt());
                    statement.setString(6, claim.scheduleId().value());
                    statement.setLong(7, now.toEpochMilli());
                    if (statement.executeUpdate() == 1) {
                        owned.add(new Claim(claim.scheduleId(), claim.jobId(), claim.executionId(),
                                claim.scheduledAt(), instanceId, Instant.ofEpochMilli(leaseUntil),
                                claim.attempt(), claim.shardIndex(), claim.shardTotal(),
                                claim.catchUpRemaining(), claim.fireId()));
                    }
                }
            }
            connection.commit();
            return owned;
        } catch (SQLException e) {
            JdbcConnections.rollbackQuietly(connection);
            throw HoraeException.store("failed to claim due schedules", e);
        } finally {
            JdbcConnections.resetAutoCommitQuietly(connection);
            JdbcConnections.closeQuietly(connection);
        }
    }

    private static Claim readClaim(ResultSet rs) throws SQLException {
        String scheduleId = rs.getString("schedule_id");
        String group = rs.getString("job_group");
        String name = rs.getString("job_name");
        String tenant = rs.getString("tenant");
        int failures = rs.getInt("failures");
        int catchUp = rs.getInt("catch_up_remaining");
        String storedFireId = rs.getString("fire_id");
        UUID fireId = storedFireId == null ? UUID.randomUUID() : UUID.fromString(storedFireId);
        return new Claim(new ScheduleId(scheduleId), new JobId(group, name, tenant),
                UUID.randomUUID(), Instant.ofEpochMilli(rs.getLong("next_fire_at")),
                null, null, failures + 1, 0, 1, catchUp, fireId);
    }
}
