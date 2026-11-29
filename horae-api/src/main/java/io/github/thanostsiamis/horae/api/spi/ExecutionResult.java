package io.github.thanostsiamis.horae.api.spi;

public record ExecutionResult(boolean succeeded, boolean wasSkipped, String error) {

    public static ExecutionResult success() {
        return new ExecutionResult(true, false, null);
    }

    public static ExecutionResult failure(String error) {
        return new ExecutionResult(false, false, error);
    }

    public static ExecutionResult skipped() {
        return new ExecutionResult(false, true, null);
    }

    /** Only a terminal success or an explicit skip completes the logical fire. */
    public boolean clearsFireId() {
        return succeeded || wasSkipped;
    }
}
