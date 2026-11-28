package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.Job;
import io.github.thanostsiamis.horae.api.JobExecutionContext;

import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.function.Function;

/**
 * Maps a workload into shards, executes each shard on a virtual thread with a
 * shard-scoped {@link JobExecutionContext}, then reduces all shard results into
 * one outcome. Designed to be scheduled as a normal Horae {@link Job} and also
 * callable directly via {@link #run(JobExecutionContext)}.
 */
public final class MapReduceJob<I, S, R> implements Job {

    @FunctionalInterface
    public interface ShardTask<I, S> {
        S apply(JobExecutionContext shardContext, List<I> items) throws Exception;
    }

    private final Function<JobExecutionContext, List<I>> mapper;
    private final ShardTask<I, S> shardTask;
    private final Function<List<S>, R> reducer;
    private final int shards;
    private volatile R lastResult;

    private MapReduceJob(Function<JobExecutionContext, List<I>> mapper,
                         ShardTask<I, S> shardTask,
                         Function<List<S>, R> reducer,
                         int shards) {
        this.mapper = Objects.requireNonNull(mapper, "mapper");
        this.shardTask = Objects.requireNonNull(shardTask, "shardTask");
        this.reducer = Objects.requireNonNull(reducer, "reducer");
        if (shards < 0) {
            throw HoraeException.invalidArgument("shards must not be negative; 0 derives it from the context");
        }
        this.shards = shards;
    }

    public static <I, S, R> Builder<I, S, R> builder() {
        return new Builder<>();
    }

    /** Runs the whole map/shard/reduce cycle and returns the reduced outcome. */
    public R run(JobExecutionContext parent) throws Exception {
        Objects.requireNonNull(parent, "parent");
        if (parent.shardTotal() > 1) {
            throw HoraeException.invalidArgument(
                    "MapReduceJob manages its own shards; do not set JobDefinition.shards()");
        }
        int total = shards > 0 ? shards : Math.max(1, Runtime.getRuntime().availableProcessors());
        List<I> items = Objects.requireNonNull(mapper.apply(parent), "mapper returned null");
        // Never create empty slices: an empty shard is almost always a bug in the handler.
        total = Math.min(total, Math.max(1, items.size()));
        ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
        // Results are stored by shard index so reduce is deterministic, not completion-ordered.
        List<S> shardResults = new ArrayList<>(java.util.Collections.nCopies(total, null));
        List<Future<?>> futures = new ArrayList<>(total);
        try {
            for (int index = 0; index < total; index++) {
                int shardIndex = index;
                List<I> slice = List.copyOf(items.subList(Shards.from(items.size(), shardIndex, total),
                        Shards.to(items.size(), shardIndex, total)));
                JobExecutionContext shardContext = Shards.forShard(parent, shardIndex, total);
                futures.add(executor.submit(() ->
                        shardResults.set(shardIndex, shardTask.apply(shardContext, slice))));
            }
            for (int index = 0; index < futures.size(); index++) {
                try {
                    futures.get(index).get();
                } catch (ExecutionException failure) {
                    cancelAll(futures, executor);
                    throw new MapReduceException(index, failure.getCause());
                } catch (InterruptedException interrupted) {
                    cancelAll(futures, executor);
                    Thread.currentThread().interrupt();
                    throw interrupted;
                }
            }
        } finally {
            executor.shutdownNow();
        }
        // unmodifiable view, but tolerant of a shard deliberately returning null.
        List<S> ordered = java.util.Collections.unmodifiableList(new ArrayList<>(shardResults));
        R reduced = Objects.requireNonNull(reducer.apply(ordered), "reducer returned null");
        lastResult = reduced;
        return reduced;
    }

    private static void cancelAll(List<Future<?>> futures, ExecutorService executor) {
        for (Future<?> future : futures) {
            future.cancel(true);
        }
        executor.shutdownNow();
    }

    @Override
    public void execute(JobExecutionContext context) throws Exception {
        run(context);
    }

    public Optional<R> lastResult() {
        return Optional.ofNullable(lastResult);
    }

    public static final class Builder<I, S, R> {
        private Function<JobExecutionContext, List<I>> mapper;
        private ShardTask<I, S> shardTask;
        private Function<List<S>, R> reducer;
        private int shards = 1;

        public Builder<I, S, R> map(Function<JobExecutionContext, List<I>> mapper) {
            this.mapper = mapper;
            return this;
        }

        public Builder<I, S, R> shard(ShardTask<I, S> shardTask) {
            this.shardTask = shardTask;
            return this;
        }

        public Builder<I, S, R> reduce(Function<List<S>, R> reducer) {
            this.reducer = reducer;
            return this;
        }

        public Builder<I, S, R> shards(int shards) {
            this.shards = shards;
            return this;
        }

        public MapReduceJob<I, S, R> build() {
            return new MapReduceJob<>(mapper, shardTask, reducer, shards);
        }
    }
}
