package io.github.thanostsiamis.horae.workflow;

/**
 * Converts checkpoint values to and from the bytes held by a {@link CheckpointStore}.
 * Plug in a JSON codec here without changing the replay machinery.
 */
public interface CheckpointCodec {

    byte[] encode(Object value);

    <T> T decode(byte[] bytes, Class<T> type);
}
