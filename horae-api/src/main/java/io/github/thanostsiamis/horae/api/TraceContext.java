package io.github.thanostsiamis.horae.api;

/** W3C trace identifiers captured when a schedule is created. */
public record TraceContext(String traceId, String spanId, byte traceFlags) {

    public static final TraceContext NONE = new TraceContext("", "", (byte) 0);

    public TraceContext {
        traceId = traceId == null ? "" : traceId;
        spanId = spanId == null ? "" : spanId;
    }

    public boolean valid() {
        return !traceId.isEmpty() && !spanId.isEmpty();
    }

    @Override
    public String toString() {
        return valid() ? traceId + ":" + spanId : "none";
    }
}
