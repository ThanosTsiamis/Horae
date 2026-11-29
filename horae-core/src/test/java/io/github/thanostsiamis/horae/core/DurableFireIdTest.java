package io.github.thanostsiamis.horae.core;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.spi.Claim;
import io.github.thanostsiamis.horae.api.spi.ExecutionResult;
import io.github.thanostsiamis.horae.api.spi.JobStore;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** A logical fire keeps one idempotency key through retries and lost settlements. */
class DurableFireIdTest {

    @Test
    void fireIdSurvivesReleaseAndRecoveryButNotCompletion() {
        InMemoryJobStore store = new InMemoryJobStore();
        Instant fireAt = Instant.now().minusSeconds(1);
        ScheduleId id = ScheduleId.of("fire-id-1");
        store.register(new io.github.thanostsiamis.horae.api.spi.Registration(
                JobDefinition.named("fire-id").running(context -> {}).build(),
                Once.at(id, fireAt), MisfirePolicy.FIRE_ONCE_NOW, fireAt));

        Claim first = store.claimDue(Instant.now(), Duration.ofSeconds(30), 1).getFirst();
        store.release(first);
        Claim recovered = store.claimDue(Instant.now(), Duration.ofSeconds(30), 1).getFirst();
        assertThat(recovered.fireId()).isEqualTo(first.fireId());
        assertThat(recovered.executionId()).isNotEqualTo(first.executionId());

        store.complete(recovered, ExecutionResult.success(), Instant.now().plusSeconds(60));
        Claim next = store.claimDue(Instant.now().plusSeconds(61), Duration.ofSeconds(30), 1).getFirst();
        assertThat(next.fireId()).isNotEqualTo(first.fireId());
    }

    @Test
    void shardedAttemptsShareOneFireId() throws Exception {
        InMemoryJobStore store = new InMemoryJobStore();
        List<String> keys = new java.util.concurrent.CopyOnWriteArrayList<>();
        CountDownLatch done = new CountDownLatch(2);
        DefaultHorae node = DefaultHorae.builder().store(store).tickInterval(Duration.ofMillis(10)).build();
        node.start();
        try {
            node.schedule(JobDefinition.named("sharded-fire")
                    .running(context -> {
                        keys.add(context.idempotencyKey());
                        done.countDown();
                    }).shards(2).maxConcurrency(2).build(),
                    Once.at(ScheduleId.of("sharded-fire-1"), Instant.now().minusSeconds(1)),
                    MisfirePolicy.FIRE_ONCE_NOW);
            assertThat(done.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(keys).hasSize(2);
            String firstFire = keys.get(0).substring(0, keys.get(0).lastIndexOf(':'));
            String secondFire = keys.get(1).substring(0, keys.get(1).lastIndexOf(':'));
            assertThat(firstFire).isEqualTo(secondFire);
        } finally {
            node.close();
        }
    }

    @Test
    void lostSettlementRetriesWithTheSameIdempotencyKey() throws Exception {
        InMemoryJobStore raw = new InMemoryJobStore();
        AtomicInteger completions = new AtomicInteger();
        JobStore flaky = (JobStore) Proxy.newProxyInstance(
                JobStore.class.getClassLoader(), new Class<?>[]{JobStore.class},
                (proxy, method, args) -> {
                    if (method.getName().equals("heartbeat")) {
                        return null; // simulate a pod that lost its heartbeat
                    }
                    if (method.getName().equals("complete") && completions.getAndIncrement() == 0) {
                        throw new HoraeException("STORE_DOWN", "settlement lost");
                    }
                    try {
                        return method.invoke(raw, args);
                    } catch (InvocationTargetException e) {
                        throw e.getCause();
                    }
                });
        List<String> keys = new CopyOnWriteArrayList<>();
        CountDownLatch twice = new CountDownLatch(2);
        JobDefinition job = JobDefinition.named("durable-fire").running(context -> {
            keys.add(context.idempotencyKey());
            twice.countDown();
        }).build();
        DefaultHorae node = DefaultHorae.builder().store(flaky)
                .tickInterval(Duration.ofMillis(10)).leaseDuration(Duration.ofMillis(50))
                .shutdownTimeout(Duration.ofMillis(100)).build();
        node.start();
        try {
            node.schedule(job, Once.at(ScheduleId.of("durable-fire-1"), Instant.now().minusSeconds(1)),
                    MisfirePolicy.FIRE_ONCE_NOW);
            assertThat(twice.await(5, TimeUnit.SECONDS)).isTrue();
            assertThat(keys).hasSize(2);
            assertThat(keys.get(0)).isEqualTo(keys.get(1));
            assertThat(keys.getFirst()).contains("durable-fire");
        } finally {
            node.close();
        }
    }
}
