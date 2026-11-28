package io.github.thanostsiamis.horae.workflow;

import io.github.thanostsiamis.horae.api.HoraeException;

/** A shard failed during a map-reduce fan-out. */
public final class MapReduceException extends HoraeException {
    private final int shardIndex;

    public MapReduceException(int shardIndex, Throwable cause) {
        super("MAPREDUCE_SHARD_FAILED", "map-reduce shard " + shardIndex + " failed", cause);
        this.shardIndex = shardIndex;
    }

    public int shardIndex() {
        return shardIndex;
    }
}
