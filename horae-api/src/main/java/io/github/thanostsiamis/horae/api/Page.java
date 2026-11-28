package io.github.thanostsiamis.horae.api;

import java.util.List;

/** Immutable page of results with the total row count for navigation. */
public record Page<T>(List<T> items, long offset, long total) {

    public Page {
        items = List.copyOf(items);
    }

    public boolean hasMore() {
        return offset + items.size() < total;
    }

    public static <T> Page<T> of(List<T> items, long offset, long total) {
        return new Page<>(items, offset, total);
    }
}
