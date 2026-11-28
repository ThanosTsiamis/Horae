package io.github.thanostsiamis.horae.ops.config;

import io.github.thanostsiamis.horae.api.Horae;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.Job;
import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.Once;
import io.github.thanostsiamis.horae.api.OverlapPolicy;
import io.github.thanostsiamis.horae.api.RetryPolicy;
import io.github.thanostsiamis.horae.api.Schedule;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.cron.Cron;
import io.github.thanostsiamis.horae.api.FixedRate;
import io.github.thanostsiamis.horae.ops.json.Json;

import java.io.IOException;
import java.io.InputStream;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

/**
 * Config-as-code loader: reads a JSON file of schedule definitions and registers
 * them with a {@link Horae} instance.
 *
 * <p>Jobs are code, so the loader never instantiates them reflectively: callers
 * supply a name-to-{@link Job} map (or a resolver function). Each entry names its
 * job via {@code name} (or {@code job}), and the resolver turns that name into a
 * lambda or bean method. Schedule fields may be flat on the entry or nested under
 * a {@code schedule} object. The accepted shape is shown in
 * {@code horae-schedules.sample.json} on the classpath. Both a top-level object
 * with a {@code schedules} array and a bare array are accepted.</p>
 */
public final class ScheduleConfigLoader {

    private final Function<String, Job> jobResolver;

    public ScheduleConfigLoader(Map<String, Job> jobs) {
        Objects.requireNonNull(jobs, "jobs");
        this.jobResolver = name -> {
            Job job = jobs.get(name);
            if (job == null) {
                throw HoraeException.invalidArgument("unknown job in schedule config: " + name);
            }
            return job;
        };
    }

    public ScheduleConfigLoader(Function<String, Job> jobResolver) {
        this.jobResolver = Objects.requireNonNull(jobResolver, "jobResolver");
    }

    /** Parse without registering — useful for validation and tooling. */
    public List<ScheduleDefinition> parse(Path file) throws IOException {
        return parse(Files.readString(file, StandardCharsets.UTF_8));
    }

    public List<ScheduleDefinition> parse(String json) {
        Object root = Json.parse(json);
        List<Object> raw;
        if (root instanceof Map<?, ?> map) {
            Object schedules = map.get("schedules");
            if (!(schedules instanceof List<?> list)) {
                throw invalid("config must contain a 'schedules' array");
            }
            raw = new ArrayList<>(list);
        } else if (root instanceof List<?> list) {
            raw = new ArrayList<>(list);
        } else {
            throw invalid("config must be an object with a 'schedules' array, or a bare array");
        }
        List<ScheduleDefinition> result = new ArrayList<>();
        for (int i = 0; i < raw.size(); i++) {
            if (!(raw.get(i) instanceof Map<?, ?> entry)) {
                throw invalid("schedules[" + i + "] must be an object");
            }
            result.add(parseEntry(toMap(entry), i));
        }
        return List.copyOf(result);
    }

    /** Parse a file and register every schedule; returns the registered ids. */
    public List<ScheduleId> load(Horae horae, Path file) throws IOException {
        Objects.requireNonNull(horae, "horae");
        return register(horae, parse(file));
    }

    /** Parse a JSON string and register every schedule. */
    public List<ScheduleId> load(Horae horae, String json) {
        Objects.requireNonNull(horae, "horae");
        return register(horae, parse(json));
    }

    /** Read schedules from a classpath resource and register them. */
    public List<ScheduleId> loadClasspath(Horae horae, String resource) throws IOException {
        Objects.requireNonNull(horae, "horae");
        Objects.requireNonNull(resource, "resource");
        try (InputStream in = getClass().getResourceAsStream(resource)) {
            if (in == null) {
                throw invalid("classpath resource not found: " + resource);
            }
            return register(horae, parse(new String(in.readAllBytes(), StandardCharsets.UTF_8)));
        }
    }

    private List<ScheduleId> register(Horae horae, List<ScheduleDefinition> definitions) {
        List<ScheduleId> ids = new ArrayList<>();
        for (ScheduleDefinition definition : definitions) {
            Job task = jobResolver.apply(definition.jobName());
            ScheduleId registered = horae.schedule(definition.toJobDefinition(task),
                    definition.schedule(), definition.misfirePolicy());
            ids.add(registered);
        }
        return List.copyOf(ids);
    }

    private static ScheduleDefinition parseEntry(Map<String, Object> entry, int index) {
        String where = "schedules[" + index + "]";
        String idText = requiredString(entry, "id", where);
        ScheduleId id = ScheduleId.of(idText);
        String name = optionalString(entry, "name", optionalString(entry, "job", null, where), where);
        if (name == null || name.isBlank()) {
            throw invalid(where + " requires a 'name' (or 'job')");
        }
        JobId jobId = new JobId(
                optionalString(entry, "group", JobId.DEFAULT_GROUP, where),
                name,
                optionalString(entry, "tenant", JobId.DEFAULT_TENANT, where));

        Map<String, Object> scheduleNode = entry.containsKey("schedule")
                ? object(entry.get("schedule"), where + ".schedule")
                : entry;
        String type = requiredString(scheduleNode, "type", where + ".schedule");
        Schedule schedule = switch (type) {
            case "fixedRate" -> {
                Duration period = duration(requiredString(scheduleNode, "period", where + ".schedule"), where + ".schedule.period");
                Duration initialDelay = scheduleNode.containsKey("initialDelay")
                        ? duration(string(scheduleNode.get("initialDelay"), where + ".schedule.initialDelay"),
                                where + ".schedule.initialDelay")
                        : Duration.ZERO;
                yield FixedRate.after(id, initialDelay, period);
            }
            case "cron" -> {
                String expression = requiredString(scheduleNode, "expression", where + ".schedule");
                Cron cron = Cron.named(id, expression);
                yield scheduleNode.containsKey("zone")
                        ? cron.zone(string(scheduleNode.get("zone"), where + ".schedule.zone"))
                        : cron;
            }
            case "once" -> Once.at(id, instant(requiredString(scheduleNode, "at", where + ".schedule"), where + ".schedule.at"));
            default -> throw invalid(where + ".schedule has unknown type '" + type
                    + "' (expected fixedRate, cron or once)");
        };

        MisfirePolicy misfire = entry.containsKey("misfirePolicy")
                ? MisfirePolicy.valueOf(requiredString(entry, "misfirePolicy", where).toUpperCase())
                : MisfirePolicy.FIRE_ONCE_NOW;
        RetryPolicy retry = entry.containsKey("retry")
                ? retry(object(entry.get("retry"), where + ".retry"), where + ".retry")
                : RetryPolicy.NONE;
        Duration timeout = entry.containsKey("timeout")
                ? duration(requiredString(entry, "timeout", where), where + ".timeout")
                : null;
        JobData data = entry.containsKey("data")
                ? new JobData(stringMap(object(entry.get("data"), where + ".data")))
                : JobData.EMPTY;

        return new ScheduleDefinition(id, jobId, name, schedule, misfire, retry, timeout, data,
                integer(entry, "maxConcurrency", 1, where),
                entry.containsKey("overlapPolicy")
                        ? OverlapPolicy.valueOf(requiredString(entry, "overlapPolicy", where).toUpperCase())
                        : OverlapPolicy.FORBID,
                integer(entry, "shards", 1, where),
                integer(entry, "priority", 5, where));
    }

    private static RetryPolicy retry(Map<String, Object> node, String where) {
        RetryPolicy.Kind kind = RetryPolicy.Kind.valueOf(requiredString(node, "kind", where).toUpperCase());
        String baseText = optionalString(node, "baseDelay", "PT0S", where);
        int maxAttempts = integer(node, "maxAttempts", 1, where);
        String maxText = optionalString(node, "maxDelay", baseText, where);
        boolean jitter = node.containsKey("jitter") && Boolean.TRUE.equals(node.get("jitter"));
        return new RetryPolicy(kind,
                duration(baseText, where + ".baseDelay"),
                maxAttempts,
                duration(maxText, where + ".maxDelay"),
                jitter);
    }

    private static Map<String, Object> toMap(Map<?, ?> map) {
        Map<String, Object> result = new LinkedHashMap<>();
        map.forEach((key, value) -> result.put(String.valueOf(key), value));
        return result;
    }

    private static Map<String, Object> object(Object value, String where) {
        if (!(value instanceof Map<?, ?> map)) {
            throw invalid(where + " must be an object");
        }
        return toMap(map);
    }

    private static String requiredString(Map<String, Object> map, String key, String where) {
        String value = optionalString(map, key, null, where);
        if (value == null || value.isBlank()) {
            throw invalid(where + " requires a non-empty '" + key + "'");
        }
        return value;
    }

    private static String optionalString(Map<String, Object> map, String key, String fallback, String where) {
        if (!map.containsKey(key) || map.get(key) == null) {
            return fallback;
        }
        Object value = map.get(key);
        if (!(value instanceof String text)) {
            throw invalid(where + "." + key + " must be a string");
        }
        return text;
    }

    private static String string(Object value, String where) {
        if (!(value instanceof String text)) {
            throw invalid(where + " must be a string");
        }
        return text;
    }

    private static Map<String, String> stringMap(Map<String, Object> map) {
        Map<String, String> result = new LinkedHashMap<>();
        map.forEach((key, value) -> result.put(key, value instanceof String text ? text : String.valueOf(value)));
        return result;
    }

    private static int integer(Map<String, Object> map, String key, int fallback, String where) {
        if (!map.containsKey(key) || map.get(key) == null) {
            return fallback;
        }
        Object value = map.get(key);
        if (!(value instanceof Number number)) {
            throw invalid(where + "." + key + " must be a number");
        }
        return new BigDecimal(number.toString()).intValueExact();
    }

    private static Duration duration(String text, String where) {
        try {
            return Duration.parse(text);
        } catch (RuntimeException e) {
            throw invalid(where + " must be an ISO-8601 duration (e.g. PT30S): " + text);
        }
    }

    private static Instant instant(String text, String where) {
        try {
            return Instant.parse(text);
        } catch (RuntimeException e) {
            throw invalid(where + " must be an ISO-8601 instant: " + text);
        }
    }

    private static HoraeException invalid(String message) {
        return HoraeException.invalidArgument("invalid schedule config: " + message);
    }
}
