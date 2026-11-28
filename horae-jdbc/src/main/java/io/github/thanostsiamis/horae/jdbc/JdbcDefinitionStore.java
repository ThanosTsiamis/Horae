package io.github.thanostsiamis.horae.jdbc;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.github.thanostsiamis.horae.api.HoraeException;
import io.github.thanostsiamis.horae.api.JobData;
import io.github.thanostsiamis.horae.api.JobId;
import io.github.thanostsiamis.horae.api.MisfirePolicy;
import io.github.thanostsiamis.horae.api.OverlapPolicy;
import io.github.thanostsiamis.horae.api.RetryPolicy;
import io.github.thanostsiamis.horae.api.ScheduleId;
import io.github.thanostsiamis.horae.api.control.DefinitionStore;
import io.github.thanostsiamis.horae.api.control.JobSpec;
import io.github.thanostsiamis.horae.api.control.ScheduleSpec;
import io.github.thanostsiamis.horae.api.control.StoredSchedule;

import javax.sql.DataSource;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Shared, database-backed definitions. A pod restart never loses a schedule. */
public final class JdbcDefinitionStore implements DefinitionStore {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private final DataSource dataSource;

    public JdbcDefinitionStore(DataSource dataSource) {
        this.dataSource = Objects.requireNonNull(dataSource, "dataSource");
    }

    public void initializeSchema() {
        try (Connection connection = dataSource.getConnection();
             Statement statement = connection.createStatement()) {
            statement.execute("CREATE TABLE IF NOT EXISTS horae_definition ("
                    + "schedule_id VARCHAR(200) NOT NULL PRIMARY KEY, tenant VARCHAR(200) NOT NULL DEFAULT '', "
                    + "definition CLOB NOT NULL)");
        } catch (SQLException e) {
            throw HoraeException.store("definition schema initialization failed", e);
        }
    }

    @Override
    public void save(StoredSchedule definition) {
        String json = encode(definition);
        String id = definition.schedule().id().value();
        if (find(definition.schedule().id()).isPresent()) {
            update(id, definition.job().id().tenant(), json);
            return;
        }
        try {
            insert(id, definition.job().id().tenant(), json);
        } catch (HoraeException e) {
            if (!(e.getCause() instanceof SQLException sql) || sql.getSQLState() == null
                    || !sql.getSQLState().startsWith("23")) {
                throw e;
            }
            update(id, definition.job().id().tenant(), json);
        }
    }

    private void insert(String id, String tenant, String json) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "INSERT INTO horae_definition (schedule_id, tenant, definition) VALUES (?, ?, ?)")) {
            statement.setString(1, id);
            statement.setString(2, tenant);
            statement.setString(3, json);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("failed to insert schedule definition", e);
        }
    }

    private void update(String id, String tenant, String json) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "UPDATE horae_definition SET tenant = ?, definition = ? WHERE schedule_id = ?")) {
            statement.setString(1, tenant);
            statement.setString(2, json);
            statement.setString(3, id);
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("failed to update schedule definition", e);
        }
    }

    @Override
    public Optional<StoredSchedule> find(ScheduleId id) {
        return query(" WHERE schedule_id = ?", statement -> statement.setString(1, id.value()))
                .stream().findFirst();
    }

    @Override
    public List<StoredSchedule> list() {
        return query("", statement -> {});
    }

    @Override
    public List<StoredSchedule> list(String tenant) {
        return query(" WHERE tenant = ?", statement -> statement.setString(1, tenant));
    }

    @Override
    public List<StoredSchedule> list(String tenant, int limit, long offset) {
        return query(" WHERE tenant = ? LIMIT ? OFFSET ?", statement -> {
            statement.setString(1, tenant);
            statement.setInt(2, Math.max(0, limit));
            statement.setLong(3, Math.max(0, offset));
        });
    }

    @Override
    public long count(String tenant) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT COUNT(*) FROM horae_definition WHERE tenant = ?")) {
            statement.setString(1, tenant);
            try (ResultSet rs = statement.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        } catch (SQLException e) {
            throw HoraeException.store("failed to count definitions", e);
        }
    }

    @Override
    public void remove(ScheduleId id) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "DELETE FROM horae_definition WHERE schedule_id = ?")) {
            statement.setString(1, id.value());
            statement.executeUpdate();
        } catch (SQLException e) {
            throw HoraeException.store("failed to remove schedule definition", e);
        }
    }

    @FunctionalInterface
    private interface Binder {
        void bind(PreparedStatement statement) throws SQLException;
    }

    private List<StoredSchedule> query(String suffix, Binder binder) {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement statement = connection.prepareStatement(
                     "SELECT definition FROM horae_definition" + suffix)) {
            binder.bind(statement);
            List<StoredSchedule> result = new ArrayList<>();
            try (ResultSet rs = statement.executeQuery()) {
                while (rs.next()) {
                    result.add(decode(rs.getString("definition")));
                }
            }
            return result;
        } catch (SQLException e) {
            throw HoraeException.store("failed to load schedule definitions", e);
        }
    }

    static String encode(StoredSchedule definition) {
        try {
            JobSpec job = definition.job();
            ScheduleSpec schedule = definition.schedule();
            ObjectNode root = MAPPER.createObjectNode();
            ObjectNode id = root.putObject("id");
            id.put("group", job.id().group());
            id.put("name", job.id().name());
            id.put("tenant", job.id().tenant());
            root.put("handler", job.handler());
            ObjectNode data = root.putObject("data");
            job.data().values().forEach(data::put);
            ObjectNode retry = root.putObject("retry");
            retry.put("kind", job.retryPolicy().kind().name());
            retry.put("baseDelay", job.retryPolicy().baseDelay().toString());
            retry.put("maxAttempts", job.retryPolicy().maxAttempts());
            retry.put("maxDelay", job.retryPolicy().maxDelay().toString());
            retry.put("jitter", job.retryPolicy().jitter());
            root.put("timeout", job.timeout() == null ? null : job.timeout().toString());
            root.put("maxConcurrency", job.maxConcurrency());
            root.put("overlap", job.overlapPolicy().name());
            root.put("shards", job.shards());
            root.put("priority", job.priority());
            ArrayNode calendars = root.putArray("calendars");
            job.calendarNames().forEach(calendars::add);
            ObjectNode spec = root.putObject("schedule");
            spec.put("id", schedule.id().value());
            spec.put("type", schedule.type());
            spec.put("expression", schedule.expression());
            spec.put("zone", schedule.zone());
            spec.put("initialDelay", schedule.initialDelay() == null ? null : schedule.initialDelay().toString());
            spec.put("period", schedule.period() == null ? null : schedule.period().toString());
            spec.put("fireAt", schedule.fireAt() == null ? null : schedule.fireAt().toString());
            spec.put("misfire", schedule.misfire().name());
            root.put("enabled", definition.enabled());
            return MAPPER.writeValueAsString(root);
        } catch (Exception e) {
            throw HoraeException.store("failed to encode schedule definition", e);
        }
    }

    static StoredSchedule decode(String json) {
        try {
            JsonNode root = MAPPER.readTree(json);
            JsonNode idNode = root.get("id");
            JobId jobId = new JobId(idNode.get("group").asText(), idNode.get("name").asText(),
                    idNode.path("tenant").asText());
            Map<String, String> data = new HashMap<>();
            ((com.fasterxml.jackson.databind.node.ObjectNode) root.get("data"))
                    .properties()
                    .forEach(entry -> data.put(entry.getKey(), entry.getValue().asText()));
            JsonNode retry = root.get("retry");
            RetryPolicy policy = new RetryPolicy(
                    RetryPolicy.Kind.valueOf(retry.get("kind").asText()),
                    Duration.parse(retry.get("baseDelay").asText()),
                    retry.get("maxAttempts").asInt(),
                    Duration.parse(retry.get("maxDelay").asText()),
                    retry.path("jitter").asBoolean(false));
            Duration timeout = root.path("timeout").isNull() ? null : Duration.parse(root.get("timeout").asText());
            ArrayNode calendars = (ArrayNode) root.get("calendars");
            List<String> calendarNames = new ArrayList<>();
            calendars.forEach(node -> calendarNames.add(node.asText()));
            JobSpec job = new JobSpec(jobId, root.get("handler").asText(), new JobData(data), policy,
                    timeout, root.get("maxConcurrency").asInt(),
                    OverlapPolicy.valueOf(root.get("overlap").asText()), root.get("shards").asInt(),
                    root.get("priority").asInt(), calendarNames);
            JsonNode spec = root.get("schedule");
            JsonNode initial = spec.get("initialDelay");
            JsonNode period = spec.get("period");
            JsonNode fireAt = spec.get("fireAt");
            ScheduleSpec schedule = new ScheduleSpec(
                    ScheduleId.of(spec.get("id").asText()), spec.get("type").asText(),
                    spec.path("expression").asText(null), spec.path("zone").asText("UTC"),
                    initial == null || initial.isNull() ? null : Duration.parse(initial.asText()),
                    period == null || period.isNull() ? null : Duration.parse(period.asText()),
                    fireAt == null || fireAt.isNull() ? null : Instant.parse(fireAt.asText()),
                    MisfirePolicy.valueOf(spec.get("misfire").asText()));
            return new StoredSchedule(job, schedule, root.path("enabled").asBoolean(true));
        } catch (Exception e) {
            throw HoraeException.store("failed to decode schedule definition", e);
        }
    }
}
