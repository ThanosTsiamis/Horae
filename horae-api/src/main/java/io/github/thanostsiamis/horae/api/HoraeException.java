package io.github.thanostsiamis.horae.api;

/**
 * Base runtime exception for every Horae failure.
 *
 * <p>Unlike Quartz, Horae never forces callers to catch checked exceptions just to
 * schedule a job. Every failure carries a stable machine-readable {@link #code()}.</p>
 */
public class HoraeException extends RuntimeException {

    private final String code;

    public HoraeException(String code, String message) {
        super(message);
        this.code = code;
    }

    public HoraeException(String code, String message, Throwable cause) {
        super(message, cause);
        this.code = code;
    }

    public String code() {
        return code;
    }

    public static HoraeException invalidArgument(String message) {
        return new HoraeException("INVALID_ARGUMENT", message);
    }

    public static HoraeException notFound(String message) {
        return new HoraeException("NOT_FOUND", message);
    }

    public static HoraeException alreadyExists(String message) {
        return new HoraeException("ALREADY_EXISTS", message);
    }

    public static HoraeException scheduling(String message, Throwable cause) {
        return new HoraeException("SCHEDULING_FAILED", message, cause);
    }

    public static HoraeException store(String message, Throwable cause) {
        return new HoraeException("STORE_FAILED", message, cause);
    }
}
