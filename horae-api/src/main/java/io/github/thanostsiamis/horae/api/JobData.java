package io.github.thanostsiamis.horae.api;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;

/**
 * Immutable job parameters. String values keep the JDBC store portable and the
 * serialization format boring; structured payloads can be added as a separate codec.
 */
public record JobData(Map<String, String> values) {

    public static final JobData EMPTY = new JobData(Map.of());

    public JobData {
        Objects.requireNonNull(values, "values");
        if (values.size() > 10_000) {
            throw HoraeException.invalidArgument("job data must not exceed 10000 entries");
        }
        for (var entry : values.entrySet()) {
            if (entry.getKey() == null || entry.getKey().length() > 1000
                    || (entry.getValue() != null && entry.getValue().length() > 10_000)) {
                throw HoraeException.invalidArgument("job data keys or values are too large");
            }
        }
        long total = 0;
        for (var entry : values.entrySet()) {
            total += entry.getKey() == null ? 0 : entry.getKey().length();
            total += entry.getValue() == null ? 0 : entry.getValue().length();
        }
        if (total > 64_000) {
            throw HoraeException.invalidArgument("job data must not exceed 64000 characters in total");
        }
        values = Collections.unmodifiableMap(new LinkedHashMap<>(values));
    }

    public static JobData of(String key, String value) {
        return new JobData(Map.of(key, value));
    }

    public static JobData of(Map<String, String> values) {
        return new JobData(values);
    }

    public String get(String key) {
        return values.get(key);
    }

    public String require(String key) {
        String value = values.get(key);
        if (value == null) {
            throw HoraeException.invalidArgument("missing required job parameter: " + key);
        }
        return value;
    }

    public String getOrDefault(String key, String fallback) {
        return values.getOrDefault(key, fallback);
    }

    public int getInt(String key, int fallback) {
        String value = values.get(key);
        return value == null ? fallback : Integer.parseInt(value);
    }

    public long getLong(String key, long fallback) {
        String value = values.get(key);
        return value == null ? fallback : Long.parseLong(value);
    }

    public boolean getBoolean(String key, boolean fallback) {
        String value = values.get(key);
        return value == null ? fallback : Boolean.parseBoolean(value);
    }

    public Instant getInstant(String key) {
        String value = values.get(key);
        return value == null ? null : Instant.parse(value);
    }

    public Duration getDuration(String key) {
        String value = values.get(key);
        return value == null ? null : Duration.parse(value);
    }
}
