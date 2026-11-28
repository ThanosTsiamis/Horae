package io.github.thanostsiamis.horae.api.failure;

import io.github.thanostsiamis.horae.api.ScheduleId;

import java.util.List;
import java.util.Optional;

/** Durable attempt history and dead-letter store. */
public interface FailureStore {

    void record(AttemptRecord attempt);

    void deadLetter(DeadLetterEntry entry);

    Optional<DeadLetterEntry> findDead(String deadId);

    List<DeadLetterEntry> listDead();

    /** Bounded view for dashboards and retention sweeps. */
    default long deadCount() {
        return listDead().size();
    }

    default List<DeadLetterEntry> listDead(int limit) {
        return listDead().stream().limit(Math.max(0, limit)).toList();
    }

    default List<DeadLetterEntry> listDead(int limit, long offset) {
        return listDead().stream().skip(Math.max(0, offset)).limit(Math.max(0, limit)).toList();
    }

    void removeDead(String deadId);

    /** Called on replay so a poison job does not immediately exhaust its retries again. */
    void resetHistory(ScheduleId scheduleId);

    /** Purges durable attempt history; implementations with a history table should override. */
    default int purgeHistoryBefore(java.time.Instant cutoff, int batchLimit) {
        return 0;
    }

    default int purgeBefore(java.time.Instant cutoff, int batchLimit) {
        purgeHistoryBefore(cutoff, batchLimit);
        int removed = 0;
        for (DeadLetterEntry entry : listDead(batchLimit)) {
            if (removed >= batchLimit) {
                break;
            }
            if (entry.expiresAt() != null && entry.expiresAt().isBefore(cutoff)) {
                removeDead(entry.deadId());
                removed++;
            }
        }
        return removed;
    }
}
