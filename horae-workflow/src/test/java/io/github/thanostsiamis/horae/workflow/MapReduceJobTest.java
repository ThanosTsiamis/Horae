package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.JobDefinition;
import io.github.thanostsiamis.horae.api.JobExecutionContext;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class MapReduceJobTest {

    private static MapReduceJob<Integer, Integer, Integer> summingJob(int shards,
                                                                      List<String> keys,
                                                                      List<Integer> totals) {
        return MapReduceJob.<Integer, Integer, Integer>builder()
                .map(ctx -> java.util.stream.IntStream.range(0, 10).boxed().toList())
                .shard((ctx, items) -> {
                    keys.add(ctx.idempotencyKey());
                    totals.add(ctx.shardTotal());
                    return items.stream().mapToInt(Integer::intValue).sum();
                })
                .reduce(partials -> partials.stream().mapToInt(Integer::intValue).sum())
                .shards(shards)
                .build();
    }

    @Test
    void mapsShardsWithScopedContextsAndReducesResults() throws Exception {
        List<String> keys = Collections.synchronizedList(new ArrayList<>());
        List<Integer> totals = Collections.synchronizedList(new ArrayList<>());
        MapReduceJob<Integer, Integer, Integer> job = summingJob(3, keys, totals);

        Integer result = job.run(TestContexts.context("mr-1"));

        assertThat(result).isEqualTo(45);
        assertThat(job.lastResult()).contains(45);
        assertThat(totals).containsOnly(3);
        assertThat(keys).hasSize(3);
        assertThat(keys.stream().anyMatch(key -> key.contains(":shard:0/3"))).isTrue();
        assertThat(keys.stream().anyMatch(key -> key.contains(":shard:1/3"))).isTrue();
        assertThat(keys.stream().anyMatch(key -> key.contains(":shard:2/3"))).isTrue();
    }

    @Test
    void shardIndexesAreSynchronousWithShardTotal() throws Exception {
        AtomicInteger covered = new AtomicInteger();
        MapReduceJob<Integer, Integer, Integer> job = MapReduceJob.<Integer, Integer, Integer>builder()
                .map(ctx -> List.of(1, 2, 3, 4, 5, 6))
                .shard((ctx, items) -> {
                    assertThat(ctx.shardIndex()).isBetween(0, 2);
                    assertThat(ctx.shardTotal()).isEqualTo(3);
                    assertThat(ctx.isSharded()).isTrue();
                    assertThat(ctx.executionId()).isEqualTo(TestContexts.context("mr-2").executionId());
                    assertThat(ctx.data()).isEqualTo(TestContexts.context("mr-2").data());
                    covered.incrementAndGet();
                    return items.size();
                })
                .reduce(partials -> partials.stream().mapToInt(Integer::intValue).sum())
                .shards(3)
                .build();

        assertThat(job.run(TestContexts.context("mr-2"))).isEqualTo(6);
        assertThat(covered.get()).isEqualTo(3);
    }

    @Test
    void runsShardsInParallel() throws Exception {
        CyclicBarrier barrier = new CyclicBarrier(3);
        MapReduceJob<Integer, Integer, Integer> job = MapReduceJob.<Integer, Integer, Integer>builder()
                .map(ctx -> List.of(1, 2, 3))
                .shard((ctx, items) -> {
                    barrier.await(2, TimeUnit.SECONDS);
                    return items.size();
                })
                .reduce(partials -> partials.stream().mapToInt(Integer::intValue).sum())
                .shards(3)
                .build();

        long started = System.nanoTime();
        Integer result = job.run(TestContexts.context("mr-parallel"));
        long elapsed = Duration.ofNanos(System.nanoTime() - started).toMillis();

        assertThat(result).isEqualTo(3);
        assertThat(elapsed).isLessThan(1_500L);
    }

    @Test
    void failedShardAbortsFanOutWithItsIndex() {
        MapReduceJob<Integer, Integer, Integer> job = MapReduceJob.<Integer, Integer, Integer>builder()
                .map(ctx -> List.of(1, 2, 3, 4))
                .shard((ctx, items) -> {
                    if (ctx.shardIndex() == 1) {
                        throw new IllegalStateException("shard failed");
                    }
                    return items.size();
                })
                .reduce(partials -> partials.stream().mapToInt(Integer::intValue).sum())
                .shards(2)
                .build();

        assertThatThrownBy(() -> job.run(TestContexts.context("mr-fail")))
                .isInstanceOf(MapReduceException.class)
                .satisfies(thrown -> {
                    MapReduceException failure = (MapReduceException) thrown;
                    assertThat(failure.shardIndex()).isEqualTo(1);
                    assertThat(failure.getCause()).hasMessage("shard failed");
                });
    }

    @Test
    void worksAsSchedulerJobDefinition() throws Exception {
        MapReduceJob<Integer, Integer, Integer> job = summingJob(2,
                Collections.synchronizedList(new ArrayList<>()),
                Collections.synchronizedList(new ArrayList<>()));
        JobDefinition definition = JobDefinition.named("map-reduce")
                .running(job)
                .shards(1) // MapReduceJob owns its own fan-out
                .build();
        JobExecutionContext context = TestContexts.context("mr-definition", 1);

        definition.task().execute(context);

        assertThat(job.lastResult()).contains(45);
    }

    @Test
    void rejectsSchedulerLevelSharding() {
        MapReduceJob<Integer, Integer, Integer> job = MapReduceJob.<Integer, Integer, Integer>builder()
                .map(ctx -> java.util.List.of(1, 2))
                .shard((ctx, items) -> items.size())
                .reduce(partials -> partials.stream().mapToInt(Integer::intValue).sum())
                .build();
        assertThatThrownBy(() -> job.run(TestContexts.context("mr-double", 2)))
                .isInstanceOf(io.github.thanostsiamis.horae.api.HoraeException.class)
                .hasMessageContaining("shards");
    }

    @Test
    void reduceReceivesResultsInShardOrder() throws Exception {
        MapReduceJob<Integer, String, String> job = MapReduceJob.<Integer, String, String>builder()
                .map(ctx -> java.util.List.of(1, 2, 3, 4))
                .shard((ctx, items) -> ctx.shardIndex() + ":" + items)
                .reduce(partials -> String.join("|", partials))
                .shards(4)
                .build();
        assertThat(job.run(TestContexts.context("mr-order", 1)))
                .isEqualTo("0:[1]|1:[2]|2:[3]|3:[4]");
    }

    @Test
    void derivesShardCountFromAvailableProcessorsWhenConfiguredWithZero() throws Exception {
        AtomicInteger total = new AtomicInteger();
        MapReduceJob<Integer, Integer, Integer> job = MapReduceJob.<Integer, Integer, Integer>builder()
                .map(ctx -> List.of(1, 2, 3, 4))
                .shard((ctx, items) -> {
                    total.set(ctx.shardTotal());
                    return items.size();
                })
                .reduce(partials -> partials.stream().mapToInt(Integer::intValue).sum())
                .shards(0)
                .build();

        assertThat(job.run(TestContexts.context("mr-derived", 1))).isEqualTo(4);
        assertThat(total.get()).isEqualTo(Math.min(4, Math.max(1, Runtime.getRuntime().availableProcessors())));
    }
}
