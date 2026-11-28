package io.github.thanostsiamis.horae.ops;

import io.github.thanostsiamis.horae.api.spi.OutboxRecord;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class InMemoryOutboxStoreTest {

    @Test
    void pendingIsBoundedAndOrderedByCreationTime() {
        InMemoryOutboxStore store = new InMemoryOutboxStore();
        store.append(OutboxFixtures.record("c", 3));
        store.append(OutboxFixtures.record("a", 1));
        store.append(OutboxFixtures.record("b", 2));

        assertThat(store.pending(2)).extracting(OutboxRecord::id).containsExactly("a", "b");
        store.markPublished("a", Instant.parse("2026-01-02T00:00:00Z"));
        assertThat(store.pending(10)).extracting(OutboxRecord::id).containsExactly("b", "c");
        assertThat(store.publishedCount()).isEqualTo(1);
        assertThat(store.find("a").orElseThrow().publishedAt()).isEqualTo(Instant.parse("2026-01-02T00:00:00Z"));
    }

    @Test
    void duplicateAppendIsIdempotentOnlyForIdenticalRecords() {
        InMemoryOutboxStore store = new InMemoryOutboxStore();
        OutboxRecord record = OutboxFixtures.record("a", 1);
        store.append(record);
        store.append(record);
        assertThat(store.size()).isEqualTo(1);
        assertThatThrownBy(() -> store.append(new OutboxRecord(record.id(), "other", record.headers(),
                record.payload(), record.createdAt(), null)))
                .isInstanceOf(RuntimeException.class);
    }

    @Test
    void claimFencesOtherNodesAndPublishedIsFencedByLeaseOwner() {
        InMemoryOutboxStore store = new InMemoryOutboxStore();
        store.append(OutboxFixtures.record("a", 1));
        store.append(OutboxFixtures.record("b", 2));
        Instant now = Instant.now();

        List<OutboxRecord> claimed = store.claim(2, "node-a", Duration.ofMinutes(1), now);
        assertThat(claimed).extracting(OutboxRecord::id).containsExactly("a", "b");
        assertThat(store.claim(2, "node-b", Duration.ofMinutes(1), now)).isEmpty();
        assertThat(store.pending(10)).isEmpty();

        Instant publishedAt = Instant.now();
        assertThat(store.markPublished("a", "node-b", publishedAt)).isFalse();
        assertThat(store.markPublished("a", "node-a", publishedAt)).isTrue();
        assertThat(store.find("a").orElseThrow().publishedAt()).isEqualTo(publishedAt);
        // "b" is still under node-a's lease, so it is intentionally not visible in pending().
        assertThat(store.find("b").orElseThrow().pending()).isTrue();
        assertThat(store.pending(10)).isEmpty();
        assertThat(store.claim(10, "node-b", Duration.ofMinutes(1), now.plus(Duration.ofMinutes(2))))
                .extracting(OutboxRecord::id).containsExactly("b");
    }

    @Test
    void expiredLeaseCanBeReclaimedByAnotherNode() {
        InMemoryOutboxStore store = new InMemoryOutboxStore();
        store.append(OutboxFixtures.record("a", 1));
        Instant now = Instant.now();
        assertThat(store.claim(1, "node-a", Duration.ofMillis(5), now)).hasSize(1);
        assertThat(store.claim(1, "node-b", Duration.ofMinutes(1), now.plusSeconds(1)))
                .extracting(OutboxRecord::id).containsExactly("a");
    }
}
