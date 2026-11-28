package io.github.thanostsiamis.horae.workflow;

import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectInputStream;
import java.io.ObjectOutputStream;
import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.Objects;
import java.util.UUID;

/**
 * Zero-dependency codec: common scalars have stable UTF-8 formats, everything
 * else uses Java serialization. Implement {@link CheckpointCodec} for portable
 * cross-language checkpoints.
 */
public final class JavaCheckpointCodec implements CheckpointCodec {

    public static final JavaCheckpointCodec INSTANCE = new JavaCheckpointCodec();

    @Override
    public byte[] encode(Object value) {
        Objects.requireNonNull(value, "value");
        if (value instanceof byte[] bytes) {
            return bytes.clone();
        }
        if (value instanceof String text) {
            return text.getBytes(StandardCharsets.UTF_8);
        }
        if (value instanceof Instant instant) {
            return instant.toString().getBytes(StandardCharsets.UTF_8);
        }
        if (value instanceof Duration duration) {
            return duration.toString().getBytes(StandardCharsets.UTF_8);
        }
        if (value instanceof UUID uuid) {
            return uuid.toString().getBytes(StandardCharsets.UTF_8);
        }
        if (value instanceof Enum<?> enumer) {
            return enumer.name().getBytes(StandardCharsets.UTF_8);
        }
        if (value instanceof Integer number) {
            return Integer.toString(number).getBytes(StandardCharsets.UTF_8);
        }
        if (value instanceof Long number) {
            return Long.toString(number).getBytes(StandardCharsets.UTF_8);
        }
        if (value instanceof Boolean bool) {
            return Boolean.toString(bool).getBytes(StandardCharsets.UTF_8);
        }
        if (value instanceof Double number) {
            return Double.toString(number).getBytes(StandardCharsets.UTF_8);
        }
        if (!(value instanceof Serializable)) {
            throw new CheckpointCodecException(
                    "checkpoint value of type " + value.getClass().getName() + " is not serializable", null);
        }
        try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
             ObjectOutputStream out = new ObjectOutputStream(bytes)) {
            out.writeObject(value);
            out.flush();
            return bytes.toByteArray();
        } catch (IOException e) {
            throw new CheckpointCodecException("could not encode checkpoint value", e);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private static <T extends Enum<T>> T enumValue(Class<?> type, String text) {
        return Enum.valueOf((Class<T>) type, text);
    }

    @Override
    public <T> T decode(byte[] bytes, Class<T> type) {
        Objects.requireNonNull(bytes, "bytes");
        Objects.requireNonNull(type, "type");
        if (type == byte[].class) {
            return type.cast(bytes.clone());
        }
        String text = new String(bytes, StandardCharsets.UTF_8);
        if (type == String.class) {
            return type.cast(text);
        }
        if (type == Instant.class) {
            return type.cast(Instant.parse(text));
        }
        if (type == Duration.class) {
            return type.cast(Duration.parse(text));
        }
        if (type == UUID.class) {
            return type.cast(UUID.fromString(text));
        }
        if (type == Integer.class) {
            return type.cast(Integer.valueOf(text));
        }
        if (type == Long.class) {
            return type.cast(Long.valueOf(text));
        }
        if (type == Boolean.class) {
            return type.cast(Boolean.valueOf(text));
        }
        if (type == Double.class) {
            return type.cast(Double.valueOf(text));
        }
        if (type.isEnum()) {
            return type.cast(enumValue(type, text));
        }
        try (ObjectInputStream in = new ObjectInputStream(new ByteArrayInputStream(bytes))) {
            in.setObjectInputFilter(info -> {
                String name = info.serialClass() == null ? null : info.serialClass().getName();
                if (info.depth() > 100 || info.references() > 10_000
                        || info.arrayLength() > 10_000 || info.streamBytes() > 1_000_000) {
                    return java.io.ObjectInputFilter.Status.REJECTED;
                }
                if (name == null) {
                    return java.io.ObjectInputFilter.Status.UNDECIDED;
                }
                if (name.startsWith("java.lang.") || name.startsWith("java.time.")
                        || name.startsWith("java.util.") || name.startsWith("io.github.thanostsiamis.horae.")
                        || name.startsWith("[") || name.startsWith("java.math.")) {
                    return java.io.ObjectInputFilter.Status.ALLOWED;
                }
                return java.io.ObjectInputFilter.Status.REJECTED;
            });
            Object value = in.readObject();
            return type.cast(value);
        } catch (IOException | ClassNotFoundException | ClassCastException e) {
            throw new CheckpointCodecException("could not decode checkpoint value as " + type.getName(), e);
        }
    }
}
