package io.github.thanostsiamis.horae.api.spi;

import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.ScheduleSnapshot;

import java.time.Duration;
import java.time.Instant;
import java.util.Collection;
import java.util.List;

/**
 * Deliberately narrow storage SPI. Every method is a single, atomic operation so
 * an implementation can map it to one SQL statement or one concurrent map update.
 */
public interface JobStore extends AutoCloseable {

    String instanceId();

    void register(Registration registration);

    /** Idempotent variant used when several nodes declare the same schedule at startup. */
    /** Returns true when this call inserted the schedule. */
    boolean registerIfAbsent(Registration registration);

    void unregister(ScheduleId id);

    /** Atomically claim up to {@code limit} due schedules for this instance. */
    List<Claim> claimDue(Instant now, Duration leaseDuration, int limit);

    /** Partitioned variant: implementations that index by bucket can avoid a global due scan. */
    default List<Claim> claimDue(Instant now, Duration leaseDuration, int limit, int partition) {
        return claimDue(now, leaseDuration, limit);
    }

    /**
     * Settle one execution. Implementations must ignore completions whose execution id
     * is no longer current, and must keep the lease until every shard has settled.
     */
    void complete(Claim claim, ExecutionResult result, Instant nextFireAt);

    /** Skip every shard of a claim and re-arm the schedule, regardless of completion count. */
    void skipAll(Claim claim, java.time.Instant nextFireAt);

    /** Release a claim without changing its fire time, so another pod can execute it. */
    void release(Claim claim);

    /** Extend leases for executions that are still running. */
    void heartbeat(Collection<Claim> claims, Instant leaseUntil);

    /** Re-claim work whose owner died; never re-claim more than {@code limit}. */
    List<Claim> recoverExpired(Instant now, Duration leaseDuration, int limit);

    ScheduleSnapshot state(ScheduleId id);

    List<ScheduleSnapshot> list();

    /** Bounded view for dashboards and admin APIs; implementations should push LIMIT into SQL. */
    default long count() {
        return list().size();
    }

    default List<ScheduleSnapshot> list(int limit) {
        return list().stream().limit(Math.max(0, limit)).toList();
    }

    default List<ScheduleSnapshot> list(int limit, long offset) {
        return list().stream().skip(Math.max(0, offset)).limit(Math.max(0, limit)).toList();
    }

    void pause(ScheduleId id);

    void resume(ScheduleId id);

    /** Force the next fire time to now, for manual triggering. */
    void triggerNow(ScheduleId id, Instant now);

    /** Clear the attempt counter and re-arm a schedule during a DLQ replay. */
    void resetFailures(ScheduleId id, Instant nextFireAt);

    /** Release every lease held by this instance on shutdown, for immediate failover. */
    void releaseOwner(String instanceId);

    @Override
    void close();
}
