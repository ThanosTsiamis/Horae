package io.github.thanostsiamis.horae.api;

/** Bounded page request: at most 1000 rows, never negative offsets. */
public record PageRequest(int limit, long offset) {

    public static final int MAX_LIMIT = 1000;
    public static final PageRequest DEFAULT = new PageRequest(100, 0);

    public PageRequest {
        if (limit < 1 || limit > MAX_LIMIT) {
            throw HoraeException.invalidArgument("page limit must be between 1 and " + MAX_LIMIT);
        }
        if (offset < 0) {
            throw HoraeException.invalidArgument("page offset must not be negative");
        }
    }

    public static PageRequest of(int limit, long offset) {
        return new PageRequest(limit, offset);
    }
}
